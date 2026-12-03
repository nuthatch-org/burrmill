//! The harnesses: the umbrella DataFusion beside the engine, for timings and the views on a real
//! nest (`engine-views`, `df-views`, `tpch` and the rest), kept out of the shipped graph. DuckDB,
//! where a comparison wants it, is the CLI named by `DUCKDB`, run as a separate process.
//!
//! With no subcommand it is RFC-0044 slice 1's go/no-go, which passed against DuckDB: the owned
//! operator on `net_balances`, at exact parity, across a segment sweep. DataFusion is now its
//! reference.
//!
//! The discipline is RFC-0004's and it is not decoration:
//!
//! - **Parity first, untimed, before a single figure is printed.** An earlier version of the nuthatch
//!   gate emitted its RESULT line and *then* bailed on a parity failure, so an invalid comparison
//!   could be copied into a record before anyone read the error. Timings from engines that disagree
//!   are not fast-versus-slow, they are meaningless.
//! - **Run order is a confound.** Whichever engine goes first pays to warm the page cache and the
//!   second gets it free; the first such measurement was 3.9x apart for exactly that reason.
//!   `ORDER=burrmill_first` runs it the other way. A ratio that survives both orderings is about the
//!   engines.
//! - **Repeats inside one process**, median reported. Writing a ten-thousand-file fixture costs far
//!   more than the query, so a fresh process per repeat would be measuring the fixture writer.
//! - **`BREAK_PARITY=1`** drops a row from the candidate on purpose. The run must then refuse with no
//!   RESULT line. A guard nobody has watched refuse is not a guard.

mod csv_ingest;
mod df_views;
mod duckcli;
mod engine_views;
mod fixture;
mod host_scan;
mod json_ingest;
mod oracles;
mod serve;
mod shapes;
mod tpch;

use std::path::{Path, PathBuf};
use std::time::Instant;

use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use fixture::FixtureSpec;

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

/// `is_ok()` alone is true for an **empty** value, so `FLAG=` would read as set. That exact bug
/// silently forced one ordering for a whole sweep, and it was found by the ordering control - which
/// is the point of having one.
fn env_flag(key: &str) -> bool {
    std::env::var(key)
        .map(|v| !matches!(v.trim(), "" | "0" | "false"))
        .unwrap_or(false)
}

/// **Peak** resident set size, not current.
///
/// This used to read `ps -o rss=` on macOS, which reports the process's RSS *right now*. Peak memory
/// in a fold happens while the aggregate and the answer are both live, and by the time the harness
/// asks, that moment has passed and the allocator has handed pages back. The Linux branch read
/// `VmHWM`, a true high-water mark, so the same code reported two different kinds of number
/// depending on the machine and the friendlier one came from the development laptop. That is the
/// third measurement defect found in a day and it is the same shape as the other two: the harness
/// flattering the thing it was built to check.
///
/// `getrusage` gives a genuine high-water mark on both. The unit does not agree between them -
/// bytes on macOS, kilobytes on Linux - which is a trap worth naming rather than a curiosity.
fn rss_mb() -> u64 {
    // SAFETY: `getrusage` writes a plain POD struct through the pointer and returns 0 on success.
    // Zeroed is a valid `rusage`, and nothing here retains the pointer.
    unsafe {
        let mut ru: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut ru) != 0 {
            return 0;
        }
        let max = ru.ru_maxrss as u64;
        if cfg!(target_os = "macos") {
            max >> 20
        } else {
            max >> 10
        }
    }
}

#[cfg(feature = "alloc-stats")]
mod heap;
#[cfg(feature = "alloc-stats")]
#[global_allocator]
static ALLOC: heap::Counting = heap::Counting;
#[cfg(all(
    not(feature = "alloc-stats"),
    target_os = "linux",
    not(target_env = "musl")
))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() -> anyhow::Result<()> {
    // Hosted servers run in UTC. Set here, before any thread exists.
    std::env::set_var("TZ", "UTC");
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(bench_main())
}

async fn bench_main() -> anyhow::Result<()> {
    #[cfg(all(feature = "alloc-stats", target_os = "linux"))]
    let sampled = heap::sample_peak();
    let r = run().await;
    #[cfg(feature = "alloc-stats")]
    eprintln!("HEAP\tpeak_live_mb={}", heap::peak_mb());
    #[cfg(all(feature = "alloc-stats", target_os = "linux"))]
    {
        let (rss, file, live) = *sampled.lock().unwrap();
        let mb = |b: usize| b / (1024 * 1024);
        eprintln!(
            "ATPEAK\trss_mb={}\tfile_mb={}\tanon_mb={}\tlive_mb={}",
            mb(rss),
            mb(file),
            mb(rss - file),
            mb(live)
        );
    }
    r
}

async fn run() -> anyhow::Result<()> {
    match std::env::args().nth(1).as_deref() {
        Some("inspect") => inspect(),
        Some("explain") => explain(),
        Some("fold") => fold_only(),
        Some("df-fold") => df_fold().await,
        Some("engine-analyze") => engine_views::analyze(
            &std::env::args()
                .nth(2)
                .ok_or_else(|| anyhow::anyhow!("usage: engine-analyze <nest> <view>"))?,
            &std::env::args()
                .nth(3)
                .ok_or_else(|| anyhow::anyhow!("usage: engine-analyze <nest> <view>"))?,
        ),
        Some("engine-explain") => engine_views::explain(
            &std::env::args()
                .nth(2)
                .ok_or_else(|| anyhow::anyhow!("usage: engine-explain <nest> <view>"))?,
            &std::env::args()
                .nth(3)
                .ok_or_else(|| anyhow::anyhow!("usage: engine-explain <nest> <view>"))?,
        ),
        Some("host-scan") => host_scan::run(
            &std::env::args()
                .nth(2)
                .ok_or_else(|| anyhow::anyhow!("usage: host-scan <nest> <queries.tsv>"))?,
            &std::env::args()
                .nth(3)
                .ok_or_else(|| anyhow::anyhow!("usage: host-scan <nest> <queries.tsv>"))?,
        ),
        Some("serve-views") => serve::run_views(
            &std::env::args()
                .nth(2)
                .ok_or_else(|| anyhow::anyhow!("usage: serve-views <nest>"))?,
        ),
        Some("engine-views") => engine_views::run(
            &std::env::args()
                .nth(2)
                .ok_or_else(|| anyhow::anyhow!("usage: engine-views <nest>"))?,
        ),
        Some("tpch") => tpch::run(),
        Some("csv-ingest") => csv_ingest::run(),
        Some("json-ingest") => json_ingest::run(),
        Some("serve") => serve::run(
            &std::env::args()
                .nth(2)
                .ok_or_else(|| anyhow::anyhow!("usage: serve <fixture-dir>"))?,
        ),
        Some("df-views") => {
            df_views::run(
                &std::env::args()
                    .nth(2)
                    .ok_or_else(|| anyhow::anyhow!("usage: df-views <nest-dir>"))?,
            )
            .await
        }
        Some("shapes") => shapes::run(&std::env::args().skip(2).collect::<Vec<_>>()),
        _ => bench().await,
    }
}

/// Print a segment's schema. Needed before pointing the fold at a real nest, because a nest table's
/// columns are whatever the contract's event declared and guessing them is how you get a parity
/// failure that looks like an engine bug.
fn inspect() -> anyhow::Result<()> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let path = std::env::args()
        .nth(2)
        .ok_or_else(|| anyhow::anyhow!("usage: inspect <file|dir>"))?;
    let p = PathBuf::from(&path);
    let file = if p.is_dir() {
        std::fs::read_dir(&p)?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .find(|f| f.extension().is_some_and(|x| x == "parquet"))
            .ok_or_else(|| anyhow::anyhow!("no parquet under {path}"))?
    } else {
        p
    };
    let b = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&file)?)?;
    let md = b.metadata();
    println!("file:       {}", file.display());
    println!("rows:       {}", md.file_metadata().num_rows());
    println!("row groups: {}", md.num_row_groups());
    println!("schema:");
    for f in b.schema().fields() {
        println!("  {:<28} {}", f.name(), f.data_type());
    }
    Ok(())
}

/// `EXPLAIN` against a directory of segments, without running anything.
fn explain() -> anyhow::Result<()> {
    let dir = std::env::args()
        .nth(2)
        .ok_or_else(|| anyhow::anyhow!("usage: explain <dir>"))?;
    let db = burrmill::Burrmill::open_segments("t", Path::new(&dir))?;
    let sql = std::env::args().nth(3).unwrap_or_else(|| {
        "SELECT addr, SUM(d) AS net FROM (\
           SELECT \"to\" AS addr, TRY_CAST(\"value\" AS HUGEINT) AS d FROM t \
           UNION ALL \
           SELECT \"from\" AS addr, -TRY_CAST(\"value\" AS HUGEINT) AS d FROM t\
         ) GROUP BY addr HAVING SUM(d) <> 0 ORDER BY addr"
            .into()
    });
    println!("{}", db.explain(&sql)?);
    Ok(())
}

async fn bench() -> anyhow::Result<()> {
    let spec = FixtureSpec {
        rows: env_usize("ROWS", 2_000_000),
        segments: env_usize("SEGMENTS", 1).max(1),
        addrs: env_usize("ADDRS", 512),
        // Nest-shaped by default. NARROW=1 writes the old four-column schema, which is only useful
        // for measuring what projection pushdown is worth - see fixture.rs.
        narrow: env_flag("NARROW"),
    };
    let repeats = env_usize("REPEATS", 1).max(1);
    let burrmill_first = matches!(std::env::var("ORDER").as_deref(), Ok("burrmill_first"));

    let tmp = tempfile::tempdir()?;
    let seg: PathBuf = match std::env::var("KEEP_FIXTURE") {
        Ok(d) => {
            std::fs::create_dir_all(&d)?;
            PathBuf::from(d)
        }
        Err(_) => tmp.path().to_path_buf(),
    };

    println!(
        "== RFC-0044 slice 1 gate: {} rows / {} segment(s) / {} distinct parties ==",
        spec.rows, spec.segments, spec.addrs
    );
    let t = Instant::now();
    let written = fixture::write(&seg, &spec)?;
    println!(
        "fixture: {written} files in {:?} (rss {} MB)",
        t.elapsed(),
        rss_mb()
    );

    // ---- parity, first, untimed ------------------------------------------------------------
    let (df0, _) = oracles::datafusion(&seg).await?;
    let (mut bm0, _, metrics) = oracles::burrmill(&seg)?;
    if env_flag("BREAK_PARITY") {
        bm0.pop();
    }
    if bm0 != df0 {
        let first: Vec<String> = df0
            .iter()
            .zip(bm0.iter())
            .filter(|(a, b)| a != b)
            .take(3)
            .map(|(a, b)| format!("datafusion {a:?} vs burrmill {b:?}"))
            .collect();
        anyhow::bail!(
            "PARITY FAILED for burrmill: {} rows against DataFusion's {}; first differences: \
             {first:?}. No timing is reported - a comparison between engines that disagree is \
             not a measurement.",
            bm0.len(),
            df0.len()
        );
    }
    println!(
        "parity:  verified on {} parties  (burrmill read {} rows across {} morsels, skipped {}; \
         plan {} ms, scan {} ms, merge {} ms)",
        df0.len(),
        metrics.rows_read,
        metrics.morsels,
        metrics.rows_skipped,
        metrics.plan_ms,
        metrics.scan_ms,
        metrics.merge_ms
    );

    // ---- timings, interleaved --------------------------------------------------------------
    let mut f_all = Vec::new();
    let mut b_all = Vec::new();
    for _ in 0..repeats {
        if burrmill_first {
            b_all.push(oracles::burrmill(&seg)?.1);
            f_all.push(oracles::datafusion(&seg).await?.1);
        } else {
            f_all.push(oracles::datafusion(&seg).await?.1);
            b_all.push(oracles::burrmill(&seg)?.1);
        }
    }
    f_all.sort_unstable();
    b_all.sort_unstable();
    let fm = f_all[f_all.len() / 2];
    let bm = b_all[b_all.len() / 2];

    println!(
        "RESULT\trows={}\tsegments={}\taddrs={}\trepeats={repeats}\torder={}\tdf_ms={fm}\tburrmill_ms={bm}\tburrmill_ratio={:.2}\tparity=verified\tgroups={}\trss_mb={}",
        spec.rows,
        spec.segments,
        spec.addrs,
        if burrmill_first { "burrmill_first" } else { "df_first" },
        bm as f64 / fm.max(1) as f64,
        df0.len(),
        rss_mb()
    );
    println!("df_all={f_all:?}");
    println!("burrmill_all={b_all:?}");
    Ok(())
}

/// The 6.3 memory gate: the signed fold on the DataFusion path, one mode per process so peak RSS
/// belongs to that mode. `MODE=cast` sums `CAST(text AS DECIMAL(38,0))` through the checked sum,
/// `try` the `TRY_CAST` form that becomes an exact text sum, and `stock` is DataFusion unhosted,
/// whose sum wraps: the baseline the checked state is paid against.
async fn df_fold() -> anyhow::Result<()> {
    let dir = std::env::args()
        .nth(2)
        .ok_or_else(|| anyhow::anyhow!("usage: df-fold <dir>"))?;
    let mode = std::env::var("MODE").unwrap_or_else(|_| "cast".into());
    // One fold by default: allocator retention builds across folds in a process, so the peak of
    // five is not the peak of one. Take latency medians with REPEATS=5 in a separate run.
    let repeats = env_usize("REPEATS", 1).max(1);
    let cast = if mode == "try" { "TRY_CAST" } else { "CAST" };
    let sql = format!(
        "SELECT addr, SUM(d) AS net FROM (\
           SELECT \"to\" AS addr, {cast}(\"value\" AS DECIMAL(38,0)) AS d FROM t \
           UNION ALL \
           SELECT \"from\" AS addr, -{cast}(\"value\" AS DECIMAL(38,0)) AS d FROM t\
         ) GROUP BY addr HAVING SUM(d) <> 0 ORDER BY addr"
    );
    let mut all = Vec::new();
    let mut rows = 0usize;
    let mut digest = None;
    if mode == "stock" {
        let threads = burrmill::Limits::default().max_threads;
        let ctx =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(threads));
        ctx.register_parquet("t", &dir, ParquetReadOptions::default())
            .await?;
        for _ in 0..repeats {
            let t = Instant::now();
            let b = ctx.sql(&sql).await?.collect().await?;
            all.push(t.elapsed().as_millis());
            rows = b.iter().map(|b| b.num_rows()).sum();
            digest = parity_digest(&b)?;
        }
    } else {
        // The engine owns a runtime, and this function is already inside one.
        (all, rows, digest) = std::thread::scope(|s| {
            s.spawn(|| -> anyhow::Result<_> {
                let engine = burrmill::Engine::open_segments(Path::new(&dir))?;
                let (mut all, mut rows, mut digest) = (Vec::new(), 0, None);
                for _ in 0..repeats {
                    let t = Instant::now();
                    if env_flag("STREAM") {
                        // Nothing held: the peak is the operator's, as `fold` measures it.
                        use std::hash::Hasher;
                        let mut h = std::collections::hash_map::DefaultHasher::new();
                        let parity = env_flag("PARITY");
                        rows = 0;
                        engine.sql_for_each(&sql, |b| {
                            rows += b.num_rows();
                            if parity {
                                digest_batch(&mut h, &b).map_err(|e| {
                                    burrmill::BurrmillError::Substrate(e.to_string())
                                })?;
                            }
                            Ok(())
                        })?;
                        all.push(t.elapsed().as_millis());
                        digest = parity.then(|| h.finish());
                        continue;
                    }
                    let b = engine.sql(&sql)?;
                    all.push(t.elapsed().as_millis());
                    rows = b.iter().map(|b| b.num_rows()).sum();
                    digest = parity_digest(&b)?;
                }
                Ok((all, rows, digest))
            })
            .join()
            .expect("df-fold thread")
        })?;
    }
    all.sort_unstable();
    println!(
        "DFFOLD\tmode={mode}\tgroups={rows}\tmedian_ms={}\tall={all:?}\tpeak_rss_mb={}\tdigest={}",
        all[all.len() / 2],
        rss_mb(),
        digest.map_or("-".into(), |d: u64| format!("{d:016x}"))
    );
    Ok(())
}

/// With `PARITY=1`, an order-sensitive hash of every cell as text; off by default because the
/// copy it makes would sit inside the RSS figure it is printed next to.
fn parity_digest(
    batches: &[datafusion::arrow::record_batch::RecordBatch],
) -> anyhow::Result<Option<u64>> {
    use std::hash::Hasher;
    if !env_flag("PARITY") {
        return Ok(None);
    }
    let mut h = std::collections::hash_map::DefaultHasher::new();
    for b in batches {
        digest_batch(&mut h, b)?;
    }
    Ok(Some(h.finish()))
}

/// Row by row, so a digest built one streamed batch at a time equals one over the collected answer.
fn digest_batch(
    h: &mut std::collections::hash_map::DefaultHasher,
    b: &datafusion::arrow::record_batch::RecordBatch,
) -> anyhow::Result<()> {
    use datafusion::arrow::array::{Array, StringArray};
    use std::hash::Hash;
    let cols: Vec<_> = b
        .columns()
        .iter()
        .map(|c| datafusion::arrow::compute::cast(c, &datafusion::arrow::datatypes::DataType::Utf8))
        .collect::<Result<_, _>>()?;
    let cols: Vec<&StringArray> = cols
        .iter()
        .map(|c| c.as_any().downcast_ref().unwrap())
        .collect();
    for i in 0..b.num_rows() {
        cols.iter()
            .for_each(|c| c.is_valid(i).then(|| c.value(i)).hash(h));
    }
    Ok(())
}

/// Burrmill alone against an existing fixture, so peak RSS is the *operator's* and not a process
/// that has also instantiated a DataFusion session.
///
/// The combined harness reports its own footprint, and that number is honest about what it measures
/// but useless for the 256 MB gate: most of it is the two oracles. Reporting it as Burrmill's would
/// be the kind of flattering-by-accident measurement RFC-0004 exists to prevent - here it flatters
/// in the wrong direction, but a number that does not measure what it claims is no better for being
/// pessimistic.
fn fold_only() -> anyhow::Result<()> {
    let dir = std::env::args()
        .nth(2)
        .ok_or_else(|| anyhow::anyhow!("usage: fold <dir>"))?;
    let repeats = env_usize("REPEATS", 3).max(1);
    // **THREADS, not RAYON_NUM_THREADS.** The fold runs in its own bounded pool as of roadmap
    // 1.2c, so the ambient rayon pool no longer decides anything and setting it would silently
    // measure nothing. Defaults to the budget in `Limits`.
    let threads = env_usize("THREADS", burrmill::Limits::default().max_threads);
    let mut catalog = burrmill::Catalog::new();
    catalog.register(burrmill::SealedSegments::discover("t", Path::new(&dir))?);
    let db = burrmill::Burrmill::with_threads(catalog, threads)?;
    let sql = "SELECT addr, SUM(d) AS net FROM (\
                 SELECT \"to\" AS addr, TRY_CAST(\"value\" AS HUGEINT) AS d FROM t \
                 UNION ALL \
                 SELECT \"from\" AS addr, -TRY_CAST(\"value\" AS HUGEINT) AS d FROM t\
               ) GROUP BY addr HAVING SUM(d) <> 0 ORDER BY addr";

    let mut all = Vec::new();
    let mut rows = 0usize;
    let mut metrics = burrmill::FoldMetrics::default();
    for _ in 0..repeats {
        let t = Instant::now();
        // **Nothing is materialised here, and that is the point of this subcommand.** The RSS gate
        // is a claim about the operator, so the harness must not add a copy of the answer to the
        // thing it is measuring. `oracles::burrmill` collects into `Vec<(String, i128)>` because the
        // parity comparison needs owned rows; doing that here put a million fresh `String`s inside
        // the number and made the operator look 80 MB worse than it is. Same family of defect as
        // roadmap 1.1: a harness measuring itself.
        let answer = db.query(sql, burrmill::Limits::default())?;
        all.push(t.elapsed().as_millis());
        rows = answer.rows().len();
        metrics = answer.metrics();
    }
    all.sort_unstable();
    println!(
        "FOLD\tgroups={rows}\tmorsels={}\trows_read={}\tmedian_ms={}\tplan_ms={}\tscan_ms={}\tmerge_ms={}\tagg_mb={}\tthreads={threads}\tall={all:?}\tpeak_rss_mb={}",
        metrics.morsels,
        metrics.rows_read,
        all[all.len() / 2],
        metrics.plan_ms,
        metrics.scan_ms,
        metrics.merge_ms,
        metrics.agg_bytes >> 20,
        rss_mb()
    );
    Ok(())
}
