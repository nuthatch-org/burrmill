//! A local microbenchmark of the join TPC-H Q21 falls back to under a small pool.
//!
//! The planner rule `SpillingJoins` rewrites a hash join whose build side holds more than half
//! the statement pool into a grace hash join (`GraceHashJoinExec`), which partitions both sides to
//! the spill directory. This test builds
//! that Q21 shape over synthetic keys — a large build table asked by a smaller probe table, in
//! both a uniform and a skewed key distribution, with NULL keys in each — under a 32 MiB pool,
//! and runs it two ways:
//!
//! - the current spill fallback, unmodified: the same SQL through [`Engine`], whose plan the rule
//!   turns into a `GraceHashJoinExec`;
//! - a partitioned hash join that exists only in this test: both sides are hashed into 16
//!   partitions, a partition that does not fit in the pool is written to the spill directory as
//!   Arrow IPC, and each partition is then joined on its own with an in-memory hash table.
//!
//! Both must answer the Q21 shapes alike — the plain inner join, which checks duplicate
//! semantics (every pair of a key's build and probe rows answers once), and the `EXISTS` /
//! `NOT EXISTS` with the `<>` beside the key, which check NULL semantics (a NULL key never
//! matches, so a NULL-keyed asking row is kept by the anti join). A brute-force hash-map
//! reference over the generated rows is the third opinion. The test also prints the three
//! figures the comparison is about — bytes spilled, peak memory, elapsed — which
//! `docs/bench/q21-join-microbench-2026-12-21.md` records.
//!
//! The partitioned hash join here is the test's own, a second implementation to hold the engine's
//! against.

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{Array, Int64Array, UInt32Array};
use arrow::compute::take_record_batch;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::reader::FileReader as IpcFileReader;
use arrow::ipc::writer::FileWriter as IpcFileWriter;
use arrow::record_batch::RecordBatch;
use burrmill::{Budget, Engine, QueryMetrics};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

/// One row in `NULL_EVERY` has a NULL key. NULL rows sit in no partition: they never match.
const NULL_EVERY: usize = 997;

const POOL: usize = 32 << 20;
const PARTS: usize = 16;
const BUILD_ROWS: usize = 2_400_000;
// Over half the pool, so whichever side the build choice places, the join cannot hold it; the
// keys stay spread thin, at most two rows to a key.
const PROBE_ROWS: usize = 1_300_000;
const KEYS: i64 = 800_000;

const INNER: &str = "SELECT count(*) AS n FROM probe a JOIN build b ON a.k = b.k";
const EXISTS: &str = "SELECT count(*) AS n FROM probe a WHERE EXISTS \
    (SELECT 1 FROM build b WHERE b.k = a.k AND b.s <> a.s)";
const NOT_EXISTS: &str = "SELECT count(*) AS n FROM probe a WHERE NOT EXISTS \
    (SELECT 1 FROM build b WHERE b.k = a.k AND b.s <> a.s)";

type SchemaRef = Arc<Schema>;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Int64, false),
    ]))
}

/// A generated pair of tables: `build` holds `BUILD_ROWS`, `probe` holds `PROBE_ROWS`.
struct Tables {
    tmp: tempfile::TempDir,
    build: PathBuf,
    probe: PathBuf,
    build_rows: Vec<(Option<i64>, i64)>,
    probe_rows: Vec<(Option<i64>, i64)>,
}

impl Tables {
    /// Every key of `KEYS` three times, as `df_spilljoin`'s table; the probe asks with at most
    /// two rows to a key.
    fn uniform() -> Self {
        let build_rows: Vec<(Option<i64>, i64)> = (0..BUILD_ROWS)
            .map(|i| {
                let k = ((i as i64) * 7919) % KEYS;
                let pass = (i as i64) / KEYS;
                (null_every(i, k), pass)
            })
            .collect();
        Self::new(build_rows)
    }

    /// 80% of the build rows share 32 hot keys, 60,000 rows to a key; the rest spread over
    /// `KEYS`. The probe is as in [`Tables::uniform`], so a hot key is asked some fifty times.
    fn skewed() -> Self {
        let build_rows: Vec<(Option<i64>, i64)> = (0..BUILD_ROWS)
            .map(|i| {
                let u = i as u64;
                let k = if u % 5 < 4 {
                    (u % 32) as i64
                } else {
                    (u.wrapping_mul(2_246_822_519) % KEYS as u64) as i64
                };
                // Mixed away from `u % 4`, so the `<>` beside the key passes where keys match.
                let s = ((u.wrapping_mul(2_654_435_761) >> 33) & 3) as i64;
                (null_every(i, k), s)
            })
            .collect();
        Self::new(build_rows)
    }

    fn new(build_rows: Vec<(Option<i64>, i64)>) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let probe_rows: Vec<(Option<i64>, i64)> = (0..PROBE_ROWS)
            .map(|i| {
                let k = ((i as u64).wrapping_mul(364_479) % KEYS as u64) as i64;
                (null_every(i, k), (i % 4) as i64)
            })
            .collect();
        let build = write_parquet(&tmp.path().join("build.parquet"), &build_rows);
        let probe = write_parquet(&tmp.path().join("probe.parquet"), &probe_rows);
        assert!(
            std::fs::metadata(&build).unwrap().len() as usize > POOL / 2,
            "the build side must not fit its hash join"
        );
        Tables {
            tmp,
            build,
            probe,
            build_rows,
            probe_rows,
        }
    }
}

fn null_every(i: usize, k: i64) -> Option<i64> {
    if i.is_multiple_of(NULL_EVERY) {
        None
    } else {
        Some(k)
    }
}

/// Uncompressed, without dictionaries, so the file holds about what its rows hold decoded; as
/// `df_spilljoin` writes.
fn write_parquet(path: &Path, rows: &[(Option<i64>, i64)]) -> PathBuf {
    let schema = schema();
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .build();
    let mut w =
        ArrowWriter::try_new(File::create(path).unwrap(), schema.clone(), Some(props)).unwrap();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|(_, s)| *s).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    path.to_path_buf()
}

/// The three counts both joins must agree on, from a brute-force hash map over the rows.
#[derive(Default, PartialEq, Eq, Debug)]
struct Counts {
    /// Rows of the inner join: one per build-probe pair of a key, so duplicates multiply.
    inner: i64,
    /// Asking rows with a build row of their key whose `s` differs: Q21's `EXISTS`.
    exists: i64,
    /// The rest of the asking rows, NULL key included: Q21's `NOT EXISTS`.
    not_exists: i64,
}

fn reference(build: &[(Option<i64>, i64)], probe: &[(Option<i64>, i64)]) -> Counts {
    let mut map: HashMap<i64, Vec<i64>> = HashMap::new();
    for (k, s) in build {
        if let (Some(k), s) = (k, s) {
            map.entry(*k).or_default().push(*s);
        }
    }
    let mut c = Counts::default();
    for (k, s_a) in probe {
        match k {
            None => c.not_exists += 1,
            Some(k) => {
                if let Some(ss) = map.get(k) {
                    c.inner += ss.len() as i64;
                    if ss.iter().any(|s_b| s_b != s_a) {
                        c.exists += 1;
                    } else {
                        c.not_exists += 1;
                    }
                } else {
                    c.not_exists += 1;
                }
            }
        }
    }
    c
}

/// The current spill fallback, unmodified: the engine with a spill directory, whose rule turns
/// the join into a sort-merge join. Returns the three counts and what the statements did.
struct Fallback {
    counts: Counts,
    peak_bytes: u64,
    spilled_bytes: u64,
    elapsed_ms: u64,
}

fn fallback(t: &Tables) -> Fallback {
    let spill = t.tmp.path().join("engine-spill");
    std::fs::create_dir(&spill).unwrap();
    let e = Engine::builder()
        .parquet(&t.build, "build")
        .parquet(&t.probe, "probe")
        .budget(Budget {
            memory_bytes: POOL,
            threads: 1,
            spill: Some((spill, 4 << 30)),
        })
        .open()
        .unwrap();
    let mut counts = Counts::default();
    let mut peak = 0;
    let mut elapsed = 0;
    let mut spilled = 0;
    for (sql, slot) in [
        (INNER, &mut counts.inner),
        (EXISTS, &mut counts.exists),
        (NOT_EXISTS, &mut counts.not_exists),
    ] {
        let p = e.sql(&format!("EXPLAIN {sql}")).unwrap();
        let plan = arrow::util::pretty::pretty_format_batches(&p)
            .unwrap()
            .to_string();
        assert!(
            plan.contains("GraceHashJoinExec") && !plan.contains(" HashJoinExec"),
            "the build side is over half the pool, so the join must fall back: {plan}"
        );
        let mut m = QueryMetrics::default();
        let start = Instant::now();
        e.sql_for_each_metered(sql, Some(&mut m), |b| {
            let n = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0);
            *slot = n;
            Ok(())
        })
        .unwrap();
        peak = peak.max(m.peak_memory_bytes);
        elapsed += start.elapsed().as_millis() as u64;
        spilled += spilled_in_analyze(&e, sql);
    }
    Fallback {
        counts,
        peak_bytes: peak,
        spilled_bytes: spilled,
        elapsed_ms: elapsed,
    }
}

/// The `spilled_bytes` of every operator in an `EXPLAIN ANALYZE`, summed, as
/// `burrmill-bench/src/tpch.rs` measures it. The plan prints them human-readable
/// (`spilled_bytes=12.3 MB`), so the units are parsed.
fn spilled_in_analyze(e: &Engine, sql: &str) -> u64 {
    let b = e.sql(&format!("EXPLAIN ANALYZE {sql}")).unwrap();
    let plan = arrow::util::pretty::pretty_format_batches(&b)
        .unwrap()
        .to_string();
    let mut total = 0;
    for rest in plan.split("spilled_bytes=").skip(1) {
        let mut tokens = rest.split_whitespace();
        let (Some(num), unit) = (tokens.next(), tokens.next().unwrap_or("B")) else {
            continue;
        };
        if !num.chars().any(|c| c.is_ascii_digit()) {
            continue;
        }
        let unit = unit.trim_end_matches(|c: char| !c.is_ascii_alphabetic());
        total += human_bytes(num, unit);
    }
    total
}

fn human_bytes(num: &str, unit: &str) -> u64 {
    let n: f64 = num.parse().unwrap_or(0.0);
    let mult = match unit {
        "B" => 1.0,
        "KB" => 1e3,
        "MB" => 1e6,
        "GB" => 1e9,
        "KiB" => 1024.0,
        "MiB" => 1024.0 * 1024.0,
        "GiB" => 1024.0 * 1024.0 * 1024.0,
        _ => 0.0,
    };
    (n * mult) as u64
}

/// A partition of one side of the join: its rows, or where they went when the pool pushed them
/// out.
struct Part {
    rows: Vec<RecordBatch>,
    held: usize,
    file: Option<PathBuf>,
}

/// The pool the partitioned join holds its partitions against: a small version of what a
/// statement pool does — a fixed budget, a reservation that spills instead of growing past it,
/// and the peak it reached.
struct MiniPool {
    budget: usize,
    held: usize,
    peak: usize,
    spilled_bytes: u64,
    dir: PathBuf,
}

impl MiniPool {
    fn try_hold(&mut self, bytes: usize) -> bool {
        if self.held + bytes > self.budget {
            return false;
        }
        self.held += bytes;
        self.peak = self.peak.max(self.held);
        true
    }

    fn release(&mut self, bytes: usize) {
        self.held -= bytes;
    }

    /// Writes the fullest in-memory partition to the spill directory as Arrow IPC and releases
    /// what it held. A partition being held by a caller has had its rows taken, so it is not a
    /// candidate.
    fn spill_fullest(&mut self, all: &mut [Part]) {
        let (i, _) = all
            .iter()
            .enumerate()
            .filter(|(_, p)| !p.rows.is_empty() && p.file.is_none())
            .max_by_key(|(_, p)| p.held)
            .expect("an in-memory partition to spill");
        let file = self.dir.join(format!("part-{i}.arrow"));
        let mut w = IpcFileWriter::try_new(File::create(&file).unwrap(), &schema()).unwrap();
        for b in &all[i].rows {
            w.write(b).unwrap();
        }
        w.finish().unwrap();
        self.spilled_bytes += file.metadata().unwrap().len();
        self.release(all[i].held);
        let p = &mut all[i];
        p.rows.clear();
        p.held = 0;
        p.file = Some(file);
    }
}

/// Which partition a key hashes to: the top bits after a Fibonacci mix, so hot consecutive
/// keys land apart.
fn part(k: i64) -> usize {
    ((k as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 60) as usize
}

/// Streams `path` into the partitions at `base..base + PARTS` of `all`, spilling the fullest
/// in-memory partition whenever the pool cannot hold the next batch. Returns how many rows had
/// a NULL key, which no partition keeps.
fn partition(path: &Path, base: usize, pool: &mut MiniPool, all: &mut [Part]) -> u64 {
    let mut nulls = 0u64;
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
        .unwrap()
        .with_batch_size(65_536)
        .build()
        .unwrap();
    for batch in reader {
        let batch = batch.unwrap();
        let k = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut rows: Vec<Vec<u32>> = vec![Vec::new(); PARTS];
        for r in 0..batch.num_rows() {
            if k.is_null(r) {
                nulls += 1;
            } else {
                rows[part(k.value(r))].push(r as u32);
            }
        }
        for (p, idx) in rows.iter_mut().enumerate() {
            if idx.is_empty() {
                continue;
            }
            let sub = take_record_batch(&batch, &UInt32Array::from(std::mem::take(idx))).unwrap();
            let bytes = sub.get_array_memory_size().max(1);
            while !pool.try_hold(bytes) {
                pool.spill_fullest(all);
            }
            let i = base + p;
            all[i].held += bytes;
            all[i].rows.push(sub);
        }
    }
    nulls
}

/// The rows of partition `i`: its spill file's, if the pool took them, plus whatever it held
/// in memory besides. A read holds what the file brings against the pool, spilling other
/// partitions to make room.
fn load(all: &mut [Part], i: usize, pool: &mut MiniPool) -> Vec<RecordBatch> {
    let mut batches = Vec::new();
    if let Some(file) = all[i].file.clone() {
        for b in IpcFileReader::try_new(File::open(file).unwrap(), None).unwrap() {
            let b = b.unwrap();
            let bytes = b.get_array_memory_size().max(1);
            while !pool.try_hold(bytes) {
                pool.spill_fullest(all);
            }
            all[i].held += bytes;
            batches.push(b);
        }
    }
    batches.append(&mut all[i].rows);
    batches
}

/// The test-only partitioned hash join. Both sides are partitioned as [`partition`] describes;
/// each partition is then joined alone against an in-memory hash table of its build rows, the
/// pool spilling whatever does not fit. Duplicate semantics are the inner join's (one answer
/// per pair); NULL semantics are the equi-join's (a NULL key never matches, so a NULL-keyed
/// asking row counts to `not_exists`).
fn partitioned_hash_join(t: &Tables) -> (Counts, MiniPool, u128) {
    let mut pool = MiniPool {
        budget: POOL,
        held: 0,
        peak: 0,
        spilled_bytes: 0,
        dir: t.tmp.path().join("partitioned-spill"),
    };
    std::fs::create_dir(&pool.dir).unwrap();
    let start = Instant::now();
    let mut all: Vec<Part> = (0..2 * PARTS)
        .map(|_| Part {
            rows: Vec::new(),
            held: 0,
            file: None,
        })
        .collect();
    partition(&t.build, 0, &mut pool, &mut all);
    let probe_nulls = partition(&t.probe, PARTS, &mut pool, &mut all);

    let mut c = Counts::default();
    c.not_exists += probe_nulls as i64;
    for p in 0..PARTS {
        let build = load(&mut all, p, &mut pool);
        let mut table: HashMap<i64, Vec<i64>> = HashMap::new();
        for b in &build {
            let k = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let s = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..b.num_rows() {
                table.entry(k.value(r)).or_default().push(s.value(r));
            }
        }
        let mut table_bytes = table.len() * 24;
        for v in table.values() {
            table_bytes += v.capacity() * 8;
        }
        while !pool.try_hold(table_bytes) {
            pool.spill_fullest(&mut all);
        }

        let probe = load(&mut all, PARTS + p, &mut pool);
        for b in &probe {
            let k = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let s = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..b.num_rows() {
                if let Some(ss) = table.get(&k.value(r)) {
                    c.inner += ss.len() as i64;
                    if ss.iter().any(|s_b| *s_b != s.value(r)) {
                        c.exists += 1;
                    } else {
                        c.not_exists += 1;
                    }
                } else {
                    c.not_exists += 1;
                }
            }
        }
        pool.release(all[p].held + all[PARTS + p].held + table_bytes);
        all[p].held = 0;
        all[PARTS + p].held = 0;
    }
    (c, pool, start.elapsed().as_millis())
}

fn run(name: &str, t: &Tables) {
    let want = reference(&t.build_rows, &t.probe_rows);
    let f = fallback(t);
    assert_eq!(
        f.counts, want,
        "{name}: the spill fallback answers differently"
    );
    assert!(f.spilled_bytes > 0, "{name}: the fallback spilled nothing");
    let (c, pool, ms) = partitioned_hash_join(t);
    assert_eq!(
        c, want,
        "{name}: the partitioned hash join answers differently"
    );
    println!(
        "{name:8} | spill fallback: peak {:>5} MiB, spilled {:>5} MiB, {:>5} ms | \
         partitioned hash join: peak {:>5} MiB, spilled {:>5} MiB, {:>5} ms",
        f.peak_bytes >> 20,
        f.spilled_bytes >> 20,
        f.elapsed_ms,
        (pool.peak as u64) >> 20,
        pool.spilled_bytes >> 20,
        ms,
    );
}

#[test]
fn q21_join_microbench_uniform() {
    run("uniform", &Tables::uniform());
}

#[test]
fn q21_join_microbench_skewed() {
    run("skewed", &Tables::skewed());
}
