//! `parquet-scan`: a scan and predicate-pushdown suite against DuckDB (#746).
//!
//! TPC-H measures a whole query. This measures the scan on its own, on one generated file, so a
//! change in the reader or in what reaches it shows up without the rest of a plan. The file is
//! nest-shaped in the ways that decide whether a predicate is pushed: a leading sort column, an
//! unclustered integer, a low-cardinality dictionary string, and a wide text column the predicate
//! does not read. Four shapes:
//!
//! - `full` reads every column and every row.
//! - `project` reads two columns of every row, so projection pushdown is the only saving.
//! - `range` keeps a window of the sort column. Row-group statistics skip the groups outside it,
//!   and the page index skips the pages of a kept group that the window does not cover. The
//!   filter above the scan still runs, over what the reader emitted.
//! - `scatter` is the Q6 shape: several conjuncts on unclustered columns. Statistics skip
//!   nothing, the page index skips nothing, and the reader does not evaluate the predicate.
//!   The filter above the scan does. That is the measured choice in `df/staticfilters.rs`, not
//!   a missed pushdown, and the suite records it as such.
//!
//! Parity first, untimed, before a time is printed. `EXPLAIN ANALYZE` then says how many row
//! groups statistics skipped and how many rows the reader's filter dropped, and the run refuses
//! if that is not what the shape requires. Times are the best of `RUNS` warm runs, at `THREADS`,
//! under `BUDGET` bytes. `ROWS` (2,000,000) and `ROW_GROUP` (100,000) size the file. `CASES` is
//! `full,project,range,scatter`. `DUCKDB=<path>` runs DuckDB as that CLI rather than the bundled
//! library. `KEEP=<dir>` writes the file there and leaves it.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::basic::Compression;
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::file::statistics::Statistics;
use parquet::file::metadata::SortingColumn;

/// Rows per row group. Small enough that a range over the sort column skips groups, large enough
/// that a group is a real page of work.
const DEFAULT_ROW_GROUP: usize = 100_000;

/// How many distinct values `flag` takes. A dictionary of this size is what the reader keeps
/// rather than decoding a string per row.
const FLAGS: i64 = 8;

/// Distinct values of `day` inside one row group. The `range` case keeps a window that starts
/// in one group and ends in the next, so statistics skip the rest and the reader drops the rows
/// of the two groups the window only partly covers. A group of one value would be fully matched
/// and the reader would correctly drop nothing.
const DAYS_PER_GROUP: i64 = 10;

struct Case {
    name: &'static str,
    /// Columns the statement reads, in order.
    select: &'static str,
    /// `WHERE`, or none.
    predicate: Option<&'static str>,
    /// The page index must skip pages. A range that cuts a row group does; a predicate with no
    /// order does not.
    page_prune: bool,
    /// Statistics must skip at least one row group.
    stats_prune: bool,
}

const CASES: &[Case] = &[
    Case {
        name: "full",
        select: "count(*) AS n, CAST(sum(amount) AS BIGINT) AS s, max(note) AS m",
        predicate: None,
        page_prune: false,
        stats_prune: false,
    },
    Case {
        name: "project",
        select: "count(*) AS n, CAST(sum(amount) AS BIGINT) AS s",
        predicate: None,
        page_prune: false,
        stats_prune: false,
    },
    Case {
        name: "range",
        select: "count(*) AS n, CAST(sum(amount) AS BIGINT) AS s, max(note) AS m",
        // Ten values of `day` per group, so this window starts inside group 4 and ends inside
        // group 5. Statistics skip the rest; the page index skips pages of those two.
        predicate: Some("day >= 45 AND day < 55"),
        page_prune: true,
        stats_prune: true,
    },
    Case {
        name: "scatter",
        select: "count(*) AS n, CAST(sum(amount) AS BIGINT) AS s, max(note) AS m",
        predicate: Some("qty >= 20 AND qty < 30 AND flag = 'f3'"),
        page_prune: false,
        stats_prune: false,
    },
];

fn sql(case: &Case) -> String {
    match case.predicate {
        Some(p) => format!("SELECT {} FROM events WHERE {p}", case.select),
        None => format!("SELECT {} FROM events", case.select),
    }
}

/// One file, `events.parquet`: `day` sorted, `qty` scattered, `flag` a dictionary, `note` wide
/// and unread by any predicate, `amount` the projected payload.
pub(crate) fn write(dir: &Path, rows: usize, row_group: usize) -> anyhow::Result<PathBuf> {
    anyhow::ensure!(rows > 0, "ROWS must be at least 1");
    let row_group = row_group.max(1);
    let schema = Arc::new(Schema::new(vec![
        Field::new("day", DataType::Int64, false),
        Field::new("qty", DataType::Int64, false),
        Field::new("flag", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("note", DataType::Utf8, false),
    ]));
    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_row_count(Some(row_group))
        .set_dictionary_enabled(true)
        .set_sorting_columns(Some(vec![SortingColumn {
            column_idx: 0,
            descending: false,
            nulls_first: false,
        }]))
        .build();
    let path = dir.join("events.parquet");
    let mut w = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&path)?,
        schema.clone(),
        Some(props),
    )?;
    let mut at = 0;
    while at < rows {
        let n = (rows - at).min(row_group);
        let mut day = Vec::with_capacity(n);
        let mut qty = Vec::with_capacity(n);
        let mut flag = Vec::with_capacity(n);
        let mut amount = Vec::with_capacity(n);
        let mut note = Vec::with_capacity(n);
        for i in 0..n {
            let r = (at + i) as i64;
            // Non-decreasing, ten values to a group, so a range can cut a group in two.
            day.push(r * DAYS_PER_GROUP / row_group as i64);
            qty.push(r.wrapping_mul(7919) % 100);
            flag.push(format!("f{}", r.wrapping_mul(13) % FLAGS));
            amount.push(r);
            note.push(format!("note-{r:016x}-payload"));
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(day)),
                Arc::new(Int64Array::from(qty)),
                Arc::new(StringArray::from(flag)),
                Arc::new(Int64Array::from(amount)),
                Arc::new(StringArray::from(note)),
            ],
        )?;
        w.write(&batch)?;
        at += n;
    }
    w.close()?;
    Ok(path)
}

/// What `EXPLAIN ANALYZE` says the scan did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ScanMetrics {
    pub row_groups: usize,
    pub row_groups_matched: usize,
    pub pages_pruned: usize,
    pub rows_pruned: u64,
}

/// The integer after `name=`. A pruning metric is `N total → M matched`, and the number wanted
/// is how many were skipped, which is `N`. A counter is the integer itself.
fn metric(line: &str, name: &str) -> anyhow::Result<u64> {
    let rest = line
        .split(&format!("{name}="))
        .nth(1)
        .ok_or_else(|| anyhow::anyhow!("no {name}"))?;
    rest.split([',', ' ', ']'])
        .next()
        .ok_or_else(|| anyhow::anyhow!("no {name} value"))?
        .parse()
        .map_err(|e| anyhow::anyhow!("{name}: {e}"))
}

/// `row_groups_pruned_statistics=N total → M matched`, `page_index_pages_pruned` and
/// `pushdown_rows_pruned` off a scan line. A matched count may be followed by `-> K fully matched`.
pub(crate) fn parse_scan(plan: &str) -> anyhow::Result<ScanMetrics> {
    let line = plan
        .split(['\n', '\\'])
        .find(|l| l.contains("DataSourceExec") && l.contains("row_groups_pruned_statistics="))
        .ok_or_else(|| anyhow::anyhow!("no scan metrics in the plan"))?;
    let stats = line
        .split("row_groups_pruned_statistics=")
        .nth(1)
        .ok_or_else(|| anyhow::anyhow!("no row group statistics"))?;
    let total: usize = stats
        .split_whitespace()
        .next()
        .ok_or_else(|| anyhow::anyhow!("no row group count"))?
        .parse()?;
    let matched: usize = stats
        .split("matched")
        .next()
        .and_then(|s| s.split("→").nth(1).or_else(|| s.split("->").nth(1)))
        .ok_or_else(|| anyhow::anyhow!("no matched row groups in {stats}"))?
        .split_whitespace()
        .next()
        .ok_or_else(|| anyhow::anyhow!("no matched count"))?
        .trim_end_matches(',')
        .parse()?;
    Ok(ScanMetrics {
        row_groups: total,
        row_groups_matched: matched,
        pages_pruned: metric(line, "page_index_pages_pruned")? as usize,
        rows_pruned: metric(line, "pushdown_rows_pruned")?,
    })
}

/// The `day` column's row-group minimums, so a test can see that the writer really sorted.
pub(crate) fn day_mins(path: &Path) -> anyhow::Result<Vec<i64>> {
    let f = std::fs::File::open(path)?;
    let meta = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(f)?.metadata().clone();
    let mut mins = Vec::new();
    for g in meta.row_groups() {
        let col = g.column(0);
        let stats = col
            .statistics()
            .ok_or_else(|| anyhow::anyhow!("day has no statistics"))?;
        match stats {
            Statistics::Int64(s) => mins.push(*s.min_opt().ok_or_else(|| anyhow::anyhow!("no min"))?),
            other => anyhow::bail!("day statistics are {other:?}, not int64"),
        }
    }
    Ok(mins)
}

fn best(runs: usize, mut f: impl FnMut() -> Result<(), String>) -> Result<Duration, String> {
    let mut best = Duration::MAX;
    for _ in 0..runs.max(1) {
        let at = Instant::now();
        f()?;
        best = best.min(at.elapsed());
    }
    Ok(best)
}

fn explain(engine: &burrmill::Engine, sql: &str) -> anyhow::Result<String> {
    let batches = engine.sql(&format!("EXPLAIN ANALYZE {sql}"))?;
    let mut plan = String::new();
    for b in &batches {
        for row in burrmill::df::encode::rows(b)? {
            plan.push_str(&row.to_string());
            plan.push('\n');
        }
    }
    Ok(plan)
}

pub fn run() -> anyhow::Result<()> {
    let rows = crate::env_usize("ROWS", 2_000_000);
    let row_group = crate::env_usize("ROW_GROUP", DEFAULT_ROW_GROUP);
    let threads = crate::env_usize("THREADS", 8);
    let runs = crate::env_usize("RUNS", 3);
    let budget = crate::env_usize("BUDGET", 2 << 30);
    let which: Vec<&Case> = match std::env::var("CASES") {
        Ok(s) => {
            let names: Vec<String> = s.split(',').map(|n| n.trim().to_string()).collect();
            let picked: Vec<&Case> = CASES
                .iter()
                .filter(|c| names.iter().any(|n| n == c.name))
                .collect();
            anyhow::ensure!(!picked.is_empty(), "CASES={s}: none of full,project,range,scatter");
            picked
        }
        Err(_) => CASES.iter().collect(),
    };

    let kept = std::env::var("KEEP").ok().map(PathBuf::from);
    let tmp = tempfile::tempdir()?;
    let dir: &Path = match &kept {
        Some(d) => {
            std::fs::create_dir_all(d)?;
            d
        }
        None => tmp.path(),
    };
    let path = write(dir, rows, row_group)?;
    let bytes = std::fs::metadata(&path)?.len();
    let groups = day_mins(&path)?.len();

    let duck_cli = std::env::var("DUCKDB").ok();
    let duck = duckdb::Connection::open_in_memory()?;
    duck.execute_batch(&format!("SET threads = {threads};"))?;
    let setup = format!(
        "SET threads = {threads};\nCREATE VIEW events AS SELECT * FROM read_parquet('{}');\n",
        path.display()
    );
    if duck_cli.is_none() {
        duck.execute_batch(&setup)?;
    }
    let duck_version = match &duck_cli {
        Some(bin) => format!("CLI {bin}, {}", crate::duckcli::version(bin)?),
        None => duck.query_row("SELECT version()", [], |r| r.get::<_, String>(0))?,
    };

    let engine = burrmill::Engine::builder()
        .budget(burrmill::Budget {
            memory_bytes: budget,
            threads,
            spill: None,
        })
        .parquet(&path, "events")
        .open()?;

    println!(
        "Parquet scan over {} ({bytes} bytes, {groups} row groups, {rows} rows) at {threads} threads, best of {runs}",
        path.display()
    );
    println!("DuckDB: {duck_version}");
    println!("| case | DuckDB ms | Burrmill ms | ratio | row groups | matched | pages pruned | rows pruned in reader | answer |");
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---|");

    let ms = |d: Duration| format!("{:.0}", d.as_secs_f64() * 1e3);
    for case in &which {
        let q = sql(case);
        // Parity first, untimed.
        let want = match &duck_cli {
            None => crate::fuzz::duck_rows(&duck, &q).map_err(|e| anyhow::anyhow!("{e}"))?,
            Some(bin) => crate::duckcli::rows(bin, &setup, &q).map_err(|e| anyhow::anyhow!("{e}"))?,
        };
        let got = crate::fuzz::burrmill_rows(&engine, &q).map_err(|e| anyhow::anyhow!("{e}"))?;
        if want != got {
            anyhow::bail!(
                "{}: answers differ, DuckDB {want:?}, Burrmill {got:?}. No timing is reported.",
                case.name
            );
        }
        let plan = explain(&engine, &q)?;
        let metrics = parse_scan(&plan).map_err(|e| anyhow::anyhow!("{}: {e}\n{plan}", case.name))?;
        if case.stats_prune && metrics.row_groups_matched >= metrics.row_groups {
            anyhow::bail!(
                "{}: statistics skipped no row group ({}/{} matched)",
                case.name,
                metrics.row_groups_matched,
                metrics.row_groups
            );
        }
        if !case.stats_prune && metrics.row_groups_matched != metrics.row_groups {
            anyhow::bail!(
                "{}: statistics skipped a row group ({}/{} matched) on a predicate with no range",
                case.name,
                metrics.row_groups_matched,
                metrics.row_groups
            );
        }
        if case.page_prune && metrics.pages_pruned == 0 {
            anyhow::bail!("{}: the page index skipped no page\n{plan}", case.name);
        }
        if !case.page_prune && metrics.pages_pruned != 0 {
            anyhow::bail!(
                "{}: the page index skipped {} pages on a predicate with no order\n{plan}",
                case.name,
                metrics.pages_pruned
            );
        }
        if !case.stats_prune && metrics.rows_pruned != 0 {
            anyhow::bail!(
                "{}: the reader dropped {} rows; that predicate stays above the scan\n{plan}",
                case.name,
                metrics.rows_pruned
            );
        }

        let duck_ms = match &duck_cli {
            None => best(runs, || crate::fuzz::duck_rows(&duck, &q).map(|_| ()))
                .map_err(|e| anyhow::anyhow!("{e}"))?,
            Some(bin) => crate::duckcli::best(bin, &setup, &[&q], runs)
                .map(|(d, _)| d)
                .map_err(|e| anyhow::anyhow!("{e}"))?,
        };
        let burr_ms = best(runs, || crate::fuzz::burrmill_rows(&engine, &q).map(|_| ()))
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        println!(
            "| {} | {} | {} | {:.2}x | {} | {} | {} | {} | same |",
            case.name,
            ms(duck_ms),
            ms(burr_ms),
            burr_ms.as_secs_f64() / duck_ms.as_secs_f64().max(1e-9),
            metrics.row_groups,
            metrics.row_groups_matched,
            metrics.pages_pruned,
            metrics.rows_pruned
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sort_column_steps_once_per_row_group() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(dir.path(), 1_000, 100).unwrap();
        let mins = day_mins(&path).unwrap();
        assert_eq!(mins, (0..10).map(|g| g * DAYS_PER_GROUP).collect::<Vec<_>>());
    }

    #[test]
    fn a_range_skips_groups_and_drops_rows_in_the_one_it_cuts() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(dir.path(), 1_000, 100).unwrap();
        let engine = burrmill::Engine::builder()
            .budget(burrmill::Budget {
                memory_bytes: 64 << 20,
                threads: 2,
                spill: None,
            })
            .parquet(&path, "events")
            .open()
            .unwrap();
        // Group 0 holds day 0..9. The range keeps day 4 and 5, twenty rows, and skips the
        // other nine groups on their statistics.
        let q = "SELECT count(*) AS n FROM events WHERE day >= 4 AND day < 6";
        let plan = explain(&engine, q).unwrap();
        let m = parse_scan(&plan).unwrap();
        assert_eq!(m.row_groups, 10, "{plan}");
        assert_eq!(m.row_groups_matched, 1, "{plan}");
        assert!(m.pages_pruned > 0, "{plan}");
        let got = crate::fuzz::burrmill_rows(&engine, q).unwrap();
        assert_eq!(got, [r#"{"n":20}"#.to_string()]);
    }

    #[test]
    fn a_scattered_predicate_stays_above_the_reader() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(dir.path(), 1_000, 100).unwrap();
        let engine = burrmill::Engine::builder()
            .parquet(&path, "events")
            .open()
            .unwrap();
        let q = "SELECT count(*) AS n FROM events WHERE qty >= 20 AND qty < 30 AND flag = 'f3'";
        let plan = explain(&engine, q).unwrap();
        let m = parse_scan(&plan).unwrap();
        assert_eq!(m.row_groups_matched, m.row_groups, "{plan}");
        assert_eq!(m.pages_pruned, 0, "{plan}");
        assert_eq!(m.rows_pruned, 0, "{plan}");
    }

    #[test]
    fn the_plan_line_parses() {
        let plan = "DataSourceExec: file_groups={1 group: [[events.parquet]]}, \
            metrics=[row_groups_pruned_statistics=20 total → 2 matched -> 1 fully matched, \
            page_index_pages_pruned=4 total → 1 matched, pushdown_rows_pruned=1800000]";
        assert_eq!(
            parse_scan(plan).unwrap(),
            ScanMetrics {
                row_groups: 20,
                row_groups_matched: 2,
                pages_pruned: 4,
                rows_pruned: 1_800_000,
            }
        );
    }
}
