//! `nuthatch`: Nuthatch's query shapes, Burrmill against DuckDB, cold and warm (#517, step 0 of
//! #395). The statements are the ones in `corpus/receipts/statements.sql`,
//! `docs/bench/dashboard-statements-2026-09-27.sql` and `demo/aggregates.mjs`, read from those
//! files and run as written. Their tables are generated here into Parquet, the same bytes on every
//! machine, and both engines read those files.
//!
//! The order of a run, which the output repeats:
//!
//! 1. DuckDB is the CLI named by `DUCKDB=<path>`, refused unless it reports exactly v2.0.1
//!    (`docs/bench/nuthatch.sh` fetches it and checks the archive's sha256 first). Without
//!    `DUCKDB`, the bundled library answers and runs instead, and says which version it is.
//! 2. Every answer is compared, untimed, before any time is printed; one mismatch fails the run.
//!    `BREAK_PARITY=1` drops a row from Burrmill's answer on purpose, to watch it refuse.
//! 3. `ROUNDS` (3) rounds. In a round each shape runs a cold and a warm measurement of each engine,
//!    the engine order alternating from round to round, with the machine's load average written
//!    before and after the round.
//!
//! **Cold** is a fresh process for the engine (the Burrmill harness binary, or the DuckDB CLI) that
//! registers the tables, runs the statement once and exits, timed from spawn to exit by the parent,
//! after the fixture files' pages were evicted from the page cache with `posix_fadvise(DONTNEED)`.
//! Dropping the whole cache needs root (`/proc/sys/vm/drop_caches`), which this does not have, so
//! the program's own pages and every other file's stay cached, and the residency of the fixture is
//! measured with `mincore` and printed. **Warm** is a fresh process that runs the statement once,
//! unmeasured, and then again, the second run timed by the process itself: warm page cache, warm
//! process, registration done.
//!
//! `THREADS` (8) is both engines' thread count, `BUDGET` (2 GiB) Burrmill's memory, `FIXTURE`
//! (`target/nuthatch-517`) where the Parquet goes, `OUT` where the raw output goes, `LOAD_MAX`
//! (2.0) the one-minute load average to wait under for up to `LOAD_WAIT_SECS` (1200).

use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, Decimal128Array, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

struct Shape {
    name: &'static str,
    source: &'static str,
    sql: String,
    /// The statement's rows have an order of their own: `ORDER BY` fixes all of it.
    ordered: bool,
    tables: &'static [&'static str],
}

const EVENT_TABLES: [(&str, &str); 6] = [
    ("staking__tokens_delegated", "serviceProvider"),
    ("staking__tokens_undelegated", "serviceProvider"),
    ("staking__delegated_tokens_withdrawn", "serviceProvider"),
    ("staking__stake_delegated_withdrawn", "indexer"),
    ("staking_legacy__stake_delegated", "indexer"),
    ("staking_legacy__stake_delegated_locked", "indexer"),
];
const TRANSFER_ROWS: usize = 500_000;
const EVENT_ROWS: usize = 200_000;
const INDEXER_ROWS: usize = 100_000;
const T_ROWS: usize = 1_000_000;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("the repo root")
}

/// The statements of the three files, each picked by what it starts with and checked to be the only
/// one that does. Statements that have no order of their own (`LIMIT` with no `ORDER BY`, `ORDER BY`
/// on a column with ties, `array_agg`) are left out, because two engines may both be right and
/// differ; so are the `strict:` ones, which are Burrmill's own dialect.
fn shapes() -> anyhow::Result<Vec<Shape>> {
    let receipts = std::fs::read_to_string(root().join("corpus/receipts/statements.sql"))?;
    let receipts: Vec<&str> = receipts
        .lines()
        .filter(|l| !l.starts_with("--") && !l.starts_with("strict:") && !l.trim().is_empty())
        .collect();
    let dash =
        std::fs::read_to_string(root().join("docs/bench/dashboard-statements-2026-09-27.sql"))?;
    let mut blocks = vec![String::new()];
    for l in dash.lines() {
        if l.trim() == ";;" {
            blocks.push(String::new());
        } else {
            let b = blocks.last_mut().expect("a block");
            if !b.is_empty() {
                b.push(' ');
            }
            b.push_str(l.trim());
        }
    }
    let demo = std::fs::read_to_string(root().join("demo/aggregates.mjs"))?;
    let demo_sql = demo
        .split("sql: '")
        .nth(1)
        .and_then(|r| r.split("',").next())
        .ok_or_else(|| anyhow::anyhow!("no sql: '...' in demo/aggregates.mjs"))?
        .to_string();

    let pick = |lines: &[String], start: &str, must: &str, not: &str| -> anyhow::Result<String> {
        let found: Vec<&String> = lines
            .iter()
            .filter(|l| l.starts_with(start) && (not.is_empty() || !l.contains(not)))
            .filter(|l| must.is_empty() || l.contains(must))
            .collect();
        anyhow::ensure!(
            found.len() == 1,
            "{} statements start {start:?}",
            found.len()
        );
        Ok(found[0].clone())
    };
    let rec: Vec<String> = receipts.iter().map(|s| s.to_string()).collect();
    let receipt = |start: &str| pick(&rec, start, "", "");
    let dashboard = |start: &str, must: &str, not: &str| pick(&blocks, start, must, not);
    let events_head = "WITH events AS ( SELECT LOWER(delegator) AS delegator, 'in' AS kind, CAST(tokens AS HUGEINT) AS tok, CAST(shares AS HUGEINT) AS sh FROM";
    Ok(vec![
        Shape {
            name: "receipts-count",
            source: "corpus/receipts/statements.sql",
            sql: receipt("SELECT COUNT(*) AS n FROM transfer")?,
            ordered: false,
            tables: &["transfer"],
        },
        Shape {
            name: "receipts-hugeint-sum",
            source: "corpus/receipts/statements.sql",
            sql: receipt("SELECT who, SUM(CAST(amount AS HUGEINT))")?,
            ordered: false,
            tables: &["transfer"],
        },
        Shape {
            name: "receipts-float-aggs",
            source: "corpus/receipts/statements.sql",
            sql: receipt("SELECT who, SUM(price)")?,
            ordered: false,
            tables: &["transfer"],
        },
        Shape {
            name: "receipts-window",
            source: "corpus/receipts/statements.sql",
            sql: receipt("SELECT who, row_number() OVER")?,
            ordered: false,
            tables: &["transfer"],
        },
        Shape {
            name: "receipts-self-join",
            source: "corpus/receipts/statements.sql",
            sql: receipt("SELECT a.who, COUNT(*) AS pairs")?,
            ordered: false,
            tables: &["transfer"],
        },
        Shape {
            name: "receipts-distinct",
            source: "corpus/receipts/statements.sql",
            sql: receipt("SELECT DISTINCT who FROM transfer")?,
            ordered: false,
            tables: &["transfer"],
        },
        Shape {
            name: "dashboard-indexers-page",
            source: "docs/bench/dashboard-statements-2026-09-27.sql",
            sql: dashboard("SELECT id, CAST(staked_tokens AS VARCHAR) AS staked_tokens, CAST(locked_tokens AS VARCHAR)", "ORDER BY i.staked_tokens DESC", "")?,
            ordered: true,
            tables: &["lodestar_indexers"],
        },
        Shape {
            name: "dashboard-events-feed",
            source: "docs/bench/dashboard-statements-2026-09-27.sql",
            sql: dashboard("SELECT id, \"eventType\", indexer, delegator, tokens", "", "AND indexer = '0x")?,
            ordered: true,
            tables: &[
                "staking__tokens_delegated",
                "staking__tokens_undelegated",
                "staking__delegated_tokens_withdrawn",
                "staking__stake_delegated_withdrawn",
            ],
        },
        Shape {
            name: "dashboard-delegator-positions",
            source: "docs/bench/dashboard-statements-2026-09-27.sql",
            sql: dashboard(events_head, "", "'thaw'")?,
            ordered: true,
            tables: &[
                "staking_legacy__stake_delegated",
                "staking_legacy__stake_delegated_locked",
                "staking__tokens_delegated",
                "staking__tokens_undelegated",
            ],
        },
        Shape {
            name: "demo-grouped-sum",
            source: "demo/aggregates.mjs",
            sql: demo_sql,
            ordered: false,
            tables: &["t"],
        },
    ])
}

// ---- the fixture ----

fn dec(precision: u8, scale: i8, v: impl Iterator<Item = i128>) -> ArrayRef {
    Arc::new(
        Decimal128Array::from_iter_values(v)
            .with_precision_and_scale(precision, scale)
            .expect("precision"),
    )
}
fn text(v: impl Iterator<Item = String>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(v))
}
fn ints(v: impl Iterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(v))
}

/// An address with the provider's number in it; every third is written in capitals, which the
/// statements' `LOWER` folds.
fn address(n: u64) -> String {
    if n.is_multiple_of(3) {
        format!("0x{n:040X}")
    } else {
        format!("0x{n:040x}")
    }
}

fn write_table(
    path: &Path,
    schema: Schema,
    rows: usize,
    columns: impl Fn(std::ops::Range<usize>) -> Vec<ArrayRef>,
) -> anyhow::Result<()> {
    let schema = Arc::new(schema);
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut w = ArrowWriter::try_new(std::fs::File::create(path)?, schema.clone(), Some(props))?;
    for start in (0..rows).step_by(100_000) {
        let batch =
            RecordBatch::try_new(schema.clone(), columns(start..(start + 100_000).min(rows)))?;
        w.write(&batch)?;
        w.flush()?;
    }
    w.close()?;
    Ok(())
}

fn field(name: &str, ty: DataType) -> Field {
    Field::new(name, ty, false)
}

const TOKENS: DataType = DataType::Decimal128(38, 0);

fn write_fixture(dir: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir)?;
    // transfer: corpus/receipts' schema. Every block number is its own and every price different,
    // so a window ordered by price, and a join on block number, have one answer.
    write_table(
        &dir.join("transfer.parquet"),
        Schema::new(vec![
            field("block_number", DataType::Int64),
            field("who", DataType::Utf8),
            field("amount", DataType::Utf8),
            field("price", DataType::Float64),
        ]),
        TRANSFER_ROWS,
        |r| {
            vec![
                ints(r.clone().map(|i| i as i64)),
                text(r.clone().map(|i| format!("who{:04}", (i * 7919) % 1000))),
                text(r.clone().map(|i| format!("{}{:018}", i % 997, i * 104_729))),
                Arc::new(Float64Array::from_iter_values(
                    r.map(|i| i as f64 * 0.25 + 1.5),
                )),
            ]
        },
    )?;
    // t: demo/aggregates.mjs's merchant and two-place amount.
    write_table(
        &dir.join("t.parquet"),
        Schema::new(vec![
            field("merchant", DataType::Utf8),
            field("amount", DataType::Decimal128(18, 2)),
        ]),
        T_ROWS,
        |r| {
            vec![
                text(r.clone().map(|i| format!("merchant-{}", (i * 31) % 2000))),
                dec(18, 2, r.map(|i| 100 + ((i * 7919) % 99_900) as i128)),
            ]
        },
    )?;
    // The events: one table per kind, the provider in a column of its own name, every row's
    // timestamp unique across all six so `ORDER BY ts DESC` has one answer. Provider 0xa1 is the
    // statements' placeholder address; there are fifty providers and twenty thousand delegators.
    for (k, (name, provider)) in EVENT_TABLES.iter().enumerate() {
        write_table(
            &dir.join(format!("{name}.parquet")),
            Schema::new(vec![
                field("tx_hash", DataType::Utf8),
                field("log_index", DataType::Int64),
                field(provider, DataType::Utf8),
                field("delegator", DataType::Utf8),
                field("tokens", TOKENS),
                field("shares", TOKENS),
                field("block_timestamp", DataType::Int64),
            ]),
            EVENT_ROWS,
            |r| {
                let g = move |i: usize| i * EVENT_TABLES.len() + k;
                vec![
                    text(r.clone().map(|i| format!("0x{:064x}", g(i)))),
                    ints(r.clone().map(|i| (g(i) % 7) as i64)),
                    text(r.clone().map(|i| address(0xa1 + (g(i) * 7 % 50) as u64))),
                    text(
                        r.clone()
                            .map(|i| address(0x1000 + (g(i) * 131 % 20_000) as u64)),
                    ),
                    dec(
                        38,
                        0,
                        r.clone()
                            .map(|i| ((g(i) * 1_000_003) % 1_000_000_000_000) as i128 * 1_000_000),
                    ),
                    dec(
                        38,
                        0,
                        r.clone()
                            .map(|i| ((g(i) * 999_983) % 1_000_000_000) as i128 * 1_000),
                    ),
                    ints(r.map(|i| 1_700_000_000 + g(i) as i64 * 25)),
                ]
            },
        )?;
    }
    // lodestar_indexers: the dashboard's page of indexers; a tenth stake nothing.
    write_table(
        &dir.join("lodestar_indexers.parquet"),
        Schema::new(vec![
            field("id", DataType::Utf8),
            field("staked_tokens", TOKENS),
            field("locked_tokens", TOKENS),
            field("delegated_tokens", TOKENS),
            field("allocated_tokens", TOKENS),
            field("allocation_count", DataType::Int64),
            field("indexing_reward_cut", DataType::Int64),
            field("query_fee_cut", DataType::Int64),
            field("last_delegation_parameter_update", DataType::Int64),
            field("rewards_earned", TOKENS),
            field("query_fees_collected", TOKENS),
            field("delegator_shares", TOKENS),
            field("url", DataType::Utf8),
            field("geohash", DataType::Utf8),
            field("created_at", DataType::Int64),
        ]),
        INDEXER_ROWS,
        |r| {
            let big = |m: usize, q: usize| {
                move |i: usize| ((i * m) % q) as i128 * 1_000_000_000_000_000_000
            };
            vec![
                text(r.clone().map(|i| address(0x5000 + i as u64))),
                dec(
                    38,
                    0,
                    r.clone().map(|i| {
                        if i % 10 == 0 {
                            0
                        } else {
                            big(7919, 100_000)(i)
                        }
                    }),
                ),
                dec(38, 0, r.clone().map(big(31, 5000))),
                dec(38, 0, r.clone().map(big(104_729, 90_000))),
                dec(38, 0, r.clone().map(big(13, 70_000))),
                ints(r.clone().map(|i| (i % 40) as i64)),
                ints(r.clone().map(|i| (i % 1_000_000) as i64)),
                ints(r.clone().map(|i| (i * 3 % 1_000_000) as i64)),
                ints(r.clone().map(|i| 1_700_000_000 + i as i64)),
                dec(38, 0, r.clone().map(big(17, 80_000))),
                dec(38, 0, r.clone().map(big(19, 60_000))),
                dec(38, 0, r.clone().map(big(23, 90_000))),
                text(r.clone().map(|i| format!("https://indexer-{i}.example"))),
                text(r.clone().map(|i| format!("u{:04x}", i % 65_536))),
                ints(r.map(|i| 1_600_000_000 + i as i64)),
            ]
        },
    )?;
    // Not a drop_caches, but what the cold rounds need: the files written, so nothing is dirty.
    unsafe { libc::sync() };
    Ok(())
}

fn fixture_dir() -> PathBuf {
    std::env::var("FIXTURE")
        .map(PathBuf::from)
        .unwrap_or_else(|_| root().join("target/nuthatch-517"))
}

fn ensure_fixture(dir: &Path) -> anyhow::Result<bool> {
    let mark = dir.join(format!(
        "complete-{TRANSFER_ROWS}-{EVENT_ROWS}-{INDEXER_ROWS}-{T_ROWS}-v1"
    ));
    if mark.exists() {
        return Ok(false);
    }
    write_fixture(dir)?;
    std::fs::write(mark, "")?;
    Ok(true)
}

// ---- the page cache ----

/// Asks the kernel to drop `path`'s clean pages; no root needed, and it is a request.
/// macOS has no `posix_fadvise`, so a cold run there is whatever the cache already holds.
fn evict(path: &Path) {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        if let Ok(f) = std::fs::File::open(path) {
            // SAFETY: a valid descriptor and plain integers.
            unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
    }
}

/// Percent of `path`'s pages in the page cache, from `mincore`.
fn resident_percent(path: &Path) -> Option<f64> {
    use std::os::fd::AsRawFd;
    let f = std::fs::File::open(path).ok()?;
    let len = f.metadata().ok()?.len() as usize;
    if len == 0 {
        return Some(0.0);
    }
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
    let pages = len.div_ceil(page);
    let mut vec = vec![0u8; pages];
    // SAFETY: a read-only shared mapping of the whole file, queried and unmapped here; `vec` has a
    // byte for each page.
    unsafe {
        let m = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            f.as_raw_fd(),
            0,
        );
        if m == libc::MAP_FAILED {
            return None;
        }
        let rc = libc::mincore(m, len, vec.as_mut_ptr().cast());
        libc::munmap(m, len);
        if rc != 0 {
            return None;
        }
    }
    Some(vec.iter().filter(|b| *b & 1 == 1).count() as f64 * 100.0 / pages as f64)
}

// ---- engines ----

fn burrmill_engine(
    dir: &Path,
    shape: &Shape,
    threads: usize,
    memory: usize,
) -> anyhow::Result<burrmill::Engine> {
    let mut b = burrmill::Engine::builder().budget(burrmill::Budget {
        memory_bytes: memory,
        threads,
        spill: None,
    });
    for t in shape.tables {
        b = b.parquet(&dir.join(format!("{t}.parquet")), t);
    }
    // The engine opens off the async runtime's threads, as the other harnesses do.
    std::thread::spawn(move || b.open())
        .join()
        .expect("open")
        .map_err(Into::into)
}

/// What a DuckDB session runs before the statement: its threads and a view on each Parquet file.
fn duck_setup(dir: &Path, shape: &Shape, threads: usize) -> String {
    let mut s = format!("SET threads = {threads};\n");
    for t in shape.tables {
        let _ = writeln!(
            s,
            "CREATE VIEW \"{t}\" AS SELECT * FROM read_parquet('{}');",
            dir.join(format!("{t}.parquet")).display()
        );
    }
    s
}

/// `burrmill`'s engine, off the runtime's threads, taking one statement.
fn burrmill_rows(e: &Arc<burrmill::Engine>, sql: &str) -> Result<Vec<String>, String> {
    let (e, sql) = (Arc::clone(e), sql.to_string());
    std::thread::spawn(move || crate::fuzz::burrmill_rows(&e, &sql))
        .join()
        .expect("engine thread")
}

// ---- the child: one fresh process, one engine, one statement ----

/// `nuthatch-child <burrmill|duckdb-lib> <cold|warm> <shape>`: prints `NS <n>` for the timed run in
/// `warm`, and nothing that matters in `cold`, whose time is the parent's.
pub fn child(args: &[String]) -> anyhow::Result<()> {
    let [engine, mode, name] = args else {
        anyhow::bail!("usage: nuthatch-child <burrmill|duckdb-lib> <cold|warm> <shape>");
    };
    let dir = fixture_dir();
    let (threads, memory) = (
        crate::env_usize("THREADS", 8),
        crate::env_usize("BUDGET", 2 << 30),
    );
    let all = shapes()?;
    let shape = all
        .iter()
        .find(|s| s.name == name)
        .ok_or_else(|| anyhow::anyhow!("no shape {name}"))?;
    let runs = if mode == "warm" { 2 } else { 1 };
    let mut last = Duration::ZERO;
    match engine.as_str() {
        "burrmill" => {
            let e = burrmill_engine(&dir, shape, threads, memory)?;
            let sql = shape.sql.clone();
            let took = std::thread::spawn(move || -> anyhow::Result<Duration> {
                let mut last = Duration::ZERO;
                for _ in 0..runs {
                    let at = Instant::now();
                    let batches = e.sql(&sql)?;
                    std::hint::black_box(&batches);
                    last = at.elapsed();
                }
                Ok(last)
            })
            .join()
            .expect("engine thread")?;
            last = took;
        }
        "duckdb-lib" => {
            let c = duckdb::Connection::open_in_memory()?;
            c.execute_batch(&duck_setup(&dir, shape, threads))?;
            for _ in 0..runs {
                let at = Instant::now();
                let mut stmt = c.prepare(&shape.sql)?;
                let mut rows = stmt.query([])?;
                let mut n = 0u64;
                while rows.next()?.is_some() {
                    n += 1;
                }
                std::hint::black_box(n);
                last = at.elapsed();
            }
        }
        other => anyhow::bail!("no engine {other}"),
    }
    println!("NS {}", last.as_nanos());
    Ok(())
}

// ---- the run ----

struct Out(std::fs::File);
impl Out {
    fn line(&mut self, s: impl AsRef<str>) {
        println!("{}", s.as_ref());
        let _ = writeln!(self.0, "{}", s.as_ref());
    }
}

fn loadavg() -> String {
    std::fs::read_to_string("/proc/loadavg")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "?".into())
}
fn load1() -> f64 {
    loadavg()
        .split_whitespace()
        .next()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.0)
}

fn field_of(path: &str, key: &str) -> String {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with(key))
                .map(|l| l.split_once(':').map_or("", |x| x.1).trim().to_string())
        })
        .unwrap_or_else(|| "?".into())
}

fn command_line(cmd: &str, args: &[&str]) -> String {
    Command::new(cmd)
        .args(args)
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|_| "?".into())
}

fn median(v: &[f64]) -> f64 {
    let mut s = v.to_vec();
    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
    s[s.len() / 2]
}

fn same(want: &[String], got: &[String], ordered: bool) -> bool {
    if ordered || got.len() <= 2000 {
        return crate::fuzz::float_close(want, got, ordered);
    }
    // Too many rows to match one by one, and none a float: sorted, as text.
    let (mut w, mut g) = (want.to_vec(), got.to_vec());
    w.sort();
    g.sort();
    w == g
}

pub fn run() -> anyhow::Result<()> {
    let threads = crate::env_usize("THREADS", 8);
    let memory = crate::env_usize("BUDGET", 2 << 30);
    let rounds = crate::env_usize("ROUNDS", 3);
    let dir = fixture_dir();
    let all = shapes()?;
    let only: Option<Vec<String>> = std::env::var("SHAPES")
        .ok()
        .map(|s| s.split(',').map(str::to_string).collect());
    let all: Vec<Shape> = all
        .into_iter()
        .filter(|s| only.as_ref().is_none_or(|o| o.iter().any(|n| n == s.name)))
        .collect();
    anyhow::ensure!(!all.is_empty(), "no shape selected");

    // DuckDB first: a binary that is not the pinned release stops the run before anything is built.
    let duck_cli = std::env::var("DUCKDB").ok();
    let duck_version = match &duck_cli {
        Some(bin) => format!("CLI {bin}: {}", crate::duckcli::pinned_version(bin)?),
        None => {
            let c = duckdb::Connection::open_in_memory()?;
            format!(
                "bundled library: {} (not the pinned {}; set DUCKDB=<cli> for that)",
                c.query_row("SELECT version()", [], |r| r.get::<_, String>(0))?,
                crate::duckcli::PINNED
            )
        }
    };

    let stamp = command_line("date", &["-u", "+%Y%m%dT%H%M%SZ"]);
    let out_path = std::env::var("OUT").map(PathBuf::from).unwrap_or_else(|_| {
        root().join(format!(
            "docs/bench/nuthatch-517/{stamp}-{}.txt",
            if duck_cli.is_some() { "cli" } else { "bundled" }
        ))
    });
    if let Some(p) = out_path.parent() {
        std::fs::create_dir_all(p)?;
    }
    let mut out = Out(std::fs::File::create(&out_path)?);
    let head = command_line(
        "git",
        &["-C", &root().display().to_string(), "rev-parse", "HEAD"],
    );
    let dirty = !command_line(
        "git",
        &[
            "-C",
            &root().display().to_string(),
            "status",
            "--porcelain",
            "--untracked-files=no",
        ],
    )
    .is_empty();
    out.line(format!("nuthatch-517 benchmark, {stamp}"));
    out.line(format!(
        "repo head: {head}{}",
        if dirty {
            " (+ uncommitted changes)"
        } else {
            ""
        }
    ));
    out.line(format!("burrmill: {}", burrmill::ENGINE));
    out.line(format!("duckdb: {duck_version}"));
    if let Ok(sha) = std::env::var("DUCKDB_ARCHIVE_SHA256") {
        out.line(format!(
            "duckdb archive sha256 (verified by docs/bench/nuthatch.sh before use): {sha}"
        ));
    }
    out.line(format!(
        "machine: {} | {} logical CPUs | MemTotal {} | kernel {} | {}",
        field_of("/proc/cpuinfo", "model name"),
        std::thread::available_parallelism().map_or(0, |n| n.get()),
        field_of("/proc/meminfo", "MemTotal"),
        command_line("uname", &["-sr"]),
        command_line("uname", &["-n"])
    ));
    out.line(format!("settings: {threads} threads for both engines, Burrmill memory budget {} MiB, {rounds} rounds of cold and of warm per shape", memory >> 20));
    out.line("cold: a fresh process of the engine registers the tables and runs the statement once; wall time from spawn to exit, after the fixture files' pages were evicted with posix_fadvise(DONTNEED). A true cold page cache needs root to drop (/proc/sys/vm/drop_caches), which this run does not have: the engine's own binary and libraries and all other files stay cached, and the fixture's residency is measured below.");
    out.line("warm: a fresh process runs the statement once unmeasured, then again; the second run's time, taken inside the process (DuckDB's from its CLI .timer, which rounds to 1 ms): warm page cache, warm process, tables registered.");

    if ensure_fixture(&dir)? {
        out.line(format!("fixture written to {}", dir.display()));
    } else {
        out.line(format!("fixture reused from {}", dir.display()));
    }

    // Answers, before any time.
    out.line("\n== answers (untimed; one mismatch fails the run) ==");
    let bundled = duckdb::Connection::open_in_memory()?;
    for s in &all {
        let engine = Arc::new(burrmill_engine(&dir, s, threads, memory)?);
        let mut got = burrmill_rows(&engine, &s.sql)
            .map_err(|e| anyhow::anyhow!("Burrmill refused {}: {e}", s.name))?;
        if crate::env_flag("BREAK_PARITY") && got.pop().is_none() {
            got.push("\"BREAK_PARITY\"".into());
        }
        let setup = duck_setup(&dir, s, threads);
        let want = match &duck_cli {
            Some(bin) => crate::duckcli::rows(bin, &setup, &s.sql)
                .map_err(|e| anyhow::anyhow!("DuckDB on {}: {e}", s.name))?,
            None => {
                bundled.execute_batch(&setup.replace("CREATE VIEW", "CREATE OR REPLACE VIEW"))?;
                crate::fuzz::duck_rows(&bundled, &s.sql)
                    .map_err(|e| anyhow::anyhow!("DuckDB on {}: {e}", s.name))?
            }
        };
        let ok = same(&want, &got, s.ordered);
        out.line(format!(
            "{:<32} {:>8} rows burrmill, {:>8} rows duckdb: {} [{}]",
            s.name,
            got.len(),
            want.len(),
            if ok {
                "answers agree"
            } else {
                "ANSWERS DIFFER"
            },
            s.source
        ));
        std::thread::spawn(move || drop(engine))
            .join()
            .expect("drop engine");
        anyhow::ensure!(
            ok,
            "{}: Burrmill's answer differs from DuckDB's; no time was printed",
            s.name
        );
    }
    out.line("all answers agree");

    // Load: wait for it to settle, then run regardless and write down what it was.
    let (max, wait) = (
        std::env::var("LOAD_MAX")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2.0),
        crate::env_usize("LOAD_WAIT_SECS", 1200),
    );
    let waited = Instant::now();
    while load1() > max && waited.elapsed().as_secs() < wait as u64 {
        std::thread::sleep(Duration::from_secs(20));
    }
    out.line(format!(
        "\nload before the rounds: {} (waited {} s for one-minute load under {max}{})",
        loadavg(),
        waited.elapsed().as_secs(),
        if load1() > max {
            "; still above it, running anyway"
        } else {
            ""
        }
    ));

    let me = std::env::current_exe()?;
    // cold, warm; burrmill, duck: seconds per round
    let mut times: Vec<[[Vec<f64>; 2]; 2]> = all.iter().map(|_| Default::default()).collect();
    out.line("\n== raw rounds (milliseconds) ==");
    for round in 1..=rounds {
        out.line(format!(
            "round {round}/{rounds} loadavg before: {}",
            loadavg()
        ));
        for (i, s) in all.iter().enumerate() {
            let order: [usize; 2] = if round % 2 == 1 { [0, 1] } else { [1, 0] };
            for mode in ["cold", "warm"] {
                for e in order {
                    let evict_all = || {
                        s.tables
                            .iter()
                            .for_each(|t| evict(&dir.join(format!("{t}.parquet"))))
                    };
                    if mode == "cold" {
                        evict_all();
                    }
                    let (who, secs) = if e == 0 {
                        let at = Instant::now();
                        let o = Command::new(&me)
                            .args(["nuthatch-child", "burrmill", mode, s.name])
                            .env("FIXTURE", &dir)
                            .env("THREADS", threads.to_string())
                            .env("BUDGET", memory.to_string())
                            .output()?;
                        let wall = at.elapsed().as_secs_f64();
                        anyhow::ensure!(
                            o.status.success(),
                            "burrmill child on {}: {}",
                            s.name,
                            String::from_utf8_lossy(&o.stderr)
                        );
                        (
                            "burrmill",
                            if mode == "cold" {
                                wall
                            } else {
                                child_ns(&o.stdout)?
                            },
                        )
                    } else {
                        let setup = duck_setup(&dir, s, threads);
                        let secs = match &duck_cli {
                            Some(bin) if mode == "cold" => {
                                crate::duckcli::wall(bin, &setup, &s.sql).map(|d| d.as_secs_f64())
                            }
                            Some(bin) => crate::duckcli::second_run(bin, &setup, &s.sql)
                                .map(|d| d.as_secs_f64()),
                            None => {
                                let at = Instant::now();
                                let o = Command::new(&me)
                                    .args(["nuthatch-child", "duckdb-lib", mode, s.name])
                                    .env("FIXTURE", &dir)
                                    .env("THREADS", threads.to_string())
                                    .output()
                                    .map_err(|e| anyhow::anyhow!("DuckDB on {}: {e}", s.name))?;
                                let wall = at.elapsed().as_secs_f64();
                                if o.status.success() {
                                    if mode == "cold" {
                                        Ok(wall)
                                    } else {
                                        child_ns(&o.stdout).map_err(|e| e.to_string())
                                    }
                                } else {
                                    Err(String::from_utf8_lossy(&o.stderr).to_string())
                                }
                            }
                        }
                        .map_err(|e| anyhow::anyhow!("DuckDB on {}: {e}", s.name))?;
                        ("duckdb", secs)
                    };
                    times[i][usize::from(mode == "warm")][e].push(secs);
                    out.line(format!(
                        "round {round} {:<30} {mode} {who:<8} {:>10.2} ms",
                        s.name,
                        secs * 1e3
                    ));
                }
            }
        }
        out.line(format!(
            "round {round}/{rounds} loadavg after: {}",
            loadavg()
        ));
    }
    // What eviction does, measured once on a table the rounds read.
    let probe = dir.join("transfer.parquet");
    let _ = std::fs::read(&probe);
    let before = resident_percent(&probe);
    evict(&probe);
    let after = resident_percent(&probe);
    out.line(format!("eviction check on transfer.parquet: {:.0}% resident after a read, {:.0}% after posix_fadvise(DONTNEED)", before.unwrap_or(f64::NAN), after.unwrap_or(f64::NAN)));

    // The table.
    out.line(format!("\n== result: median (min-max) of {rounds} rounds, milliseconds; ratio is burrmill over duckdb, below 1 is Burrmill faster =="));
    out.line(format!(
        "{:<30} | {:^38} | {:^38} | {:>6} | {:^38} | {:^38} | {:>6}",
        "shape", "cold burrmill", "cold duckdb", "ratio", "warm burrmill", "warm duckdb", "ratio"
    ));
    let cell = |v: &[f64]| {
        let (lo, hi) = (
            v.iter().cloned().fold(f64::INFINITY, f64::min),
            v.iter().cloned().fold(0.0, f64::max),
        );
        format!("{:>9.2} ({:.2}-{:.2})", median(v) * 1e3, lo * 1e3, hi * 1e3)
    };
    let mut logs = [0.0f64; 2];
    for (i, s) in all.iter().enumerate() {
        let mut row = format!("{:<30}", s.name);
        for m in 0..2 {
            let (b, d) = (&times[i][m][0], &times[i][m][1]);
            let ratio = median(b) / median(d);
            logs[m] += ratio.ln();
            let _ = write!(row, " | {:<38} | {:<38} | {ratio:>6.2}", cell(b), cell(d));
        }
        out.line(row);
    }
    let n = all.len() as f64;
    out.line(format!(
        "\ngeomean of burrmill/duckdb over {} shapes: cold {:.3}, warm {:.3}",
        all.len(),
        (logs[0] / n).exp(),
        (logs[1] / n).exp()
    ));
    out.line(format!("load after the rounds: {}", loadavg()));
    out.line(format!("raw output: {}", out_path.display()));
    Ok(())
}

fn child_ns(stdout: &[u8]) -> anyhow::Result<f64> {
    String::from_utf8_lossy(stdout)
        .lines()
        .find_map(|l| l.strip_prefix("NS ")?.trim().parse::<f64>().ok())
        .map(|ns| ns / 1e9)
        .ok_or_else(|| anyhow::anyhow!("child printed no NS line"))
}
