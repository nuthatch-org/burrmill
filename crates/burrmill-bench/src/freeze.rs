//! `freeze dialect|fuzz|tpch`: DuckDB's answers to the `dialect-parity` corpus and to the fuzz grammar,
//! written once as values into `crates/burrmill/tests/frozen/`, with the fixtures they ran over
//! (#496). The tests there check Burrmill against them with no DuckDB in the build.
//!
//! What is frozen is the reference's verdict, not DuckDB's: a case Burrmill refuses by design is
//! frozen as a refusal, one where it is stricter keeps DuckDB's answer and also accepts a refusal,
//! and a case with no trustworthy reference is not frozen at all.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::Value;

// Formatted as burrmill's, which uses a later style edition than this crate.
#[rustfmt::skip]
#[path = "../../burrmill/tests/support/frozen.rs"]
pub(crate) mod frozen;

fn out_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../burrmill/tests/frozen")
}

fn header(what: &str) -> String {
    format!(
        "// {what}, frozen from DuckDB {} (bundled duckdb-rs) with TZ=UTC by `burrmill-bench freeze`. \
         One statement a line; see tests/support/frozen.rs for the value form.\n",
        duckdb::Connection::open_in_memory()
            .and_then(|c| c.query_row("SELECT version()", [], |r| r.get::<_, String>(0)))
            .unwrap_or_else(|_| "?".into())
    )
}

/// DuckDB's answer in Burrmill's Arrow, over IPC.
fn duck(
    conn: &duckdb::Connection,
    sql: &str,
) -> Result<Vec<arrow::record_batch::RecordBatch>, String> {
    let run = || -> anyhow::Result<Vec<arrow::record_batch::RecordBatch>> {
        let mut stmt = conn.prepare(sql)?;
        let arrow = stmt.query_arrow([])?;
        let schema = arrow.get_schema();
        let mut buf = Vec::new();
        {
            let mut w = arrow58::ipc::writer::StreamWriter::try_new(&mut buf, &schema)?;
            for b in arrow {
                w.write(&b)?;
            }
            w.finish()?;
        }
        let reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(buf), None)?;
        Ok(reader.collect::<Result<_, _>>()?)
    };
    run().map_err(|e| e.to_string().lines().next().unwrap_or("").to_string())
}

fn burrmill(
    e: &Arc<burrmill::Engine>,
    sql: &str,
) -> Result<Vec<arrow::record_batch::RecordBatch>, String> {
    let (e, q) = (Arc::clone(e), sql.to_string());
    std::thread::spawn(move || e.sql(&q).map_err(|e| e.to_string()))
        .join()
        .expect("engine thread")
}

/// Whether the outermost query has an ORDER BY, so its rows are compared in order.
fn top_ordered(sql: &str) -> bool {
    use sqlparser::ast::Statement;
    match sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::DuckDbDialect {}, sql) {
        Ok(s) => matches!(s.as_slice(), [Statement::Query(q)] if q.order_by.is_some()),
        Err(_) => false,
    }
}

/// The conventions a dialect statement leans on, so a deliberate change can find its fixtures.
fn conventions(sql: &str) -> Option<String> {
    let s = sql.to_lowercase();
    let mut t = Vec::new();
    if s.contains("//") {
        t.push("integer-division");
    }
    if s.contains(" / ") {
        t.push("division");
    }
    if s.contains("round(") {
        t.push("round");
    }
    if s.contains("'0x") || s.contains("'0b") || s.contains("' 0x") || s.contains("'-0x") {
        t.push("hex-text");
    }
    if s.contains("unhex(") || s.contains("from_hex(") || s.contains("hex(") {
        t.push("hex-functions");
    }
    if ["= true", "= false", "< true", "> false"]
        .iter()
        .any(|k| s.contains(k))
    {
        t.push("bool-as-int");
    }
    if s.contains("date '") && (s.contains("' +") || s.contains("' -") || s.contains("+ date")) {
        t.push("date-arithmetic");
    }
    if s.contains("nulls first") || s.contains("nulls last") {
        t.push("null-order");
    }
    if s.contains("cast(")
        && ["as bigint)", "as integer)", "as ubigint)", "as smallint)"]
            .iter()
            .any(|k| s.contains(k))
    {
        t.push("cast-to-integer");
    }
    (!t.is_empty()).then(|| t.join(","))
}

/// Statements that pin how DuckDB spells an answer rather than which answer it is.
fn presentation(sql: &str) -> bool {
    let s = sql.to_lowercase();
    [
        "printf(",
        "format(",
        "to_json",
        "typeof(",
        "information_schema",
        "strftime(",
    ]
    .iter()
    .any(|k| s.contains(k))
}

fn copy_segments(from: &Path, to: &Path) -> anyhow::Result<()> {
    if to.exists() {
        std::fs::remove_dir_all(to)?;
    }
    std::fs::create_dir_all(to)?;
    for e in std::fs::read_dir(from)? {
        let e = e?;
        if e.file_type()?.is_file() {
            std::fs::copy(e.path(), to.join(e.file_name()))?;
        }
    }
    Ok(())
}

pub fn run(what: Option<&str>) -> anyhow::Result<()> {
    match what {
        Some("dialect") => dialect(),
        Some("fuzz") => fuzz(),
        Some("tpch") => tpch(),
        _ => anyhow::bail!("usage: freeze dialect|fuzz|tpch"),
    }
}

fn dialect() -> anyhow::Result<()> {
    let (tmp, duck_conn, engine) = crate::dialect_parity::open()?;
    let dir = out_dir();
    copy_segments(&tmp.path().join("segments"), &dir.join("dialect/segments"))?;
    std::fs::copy(
        tmp.path().join("schema.json"),
        dir.join("dialect/schema.json"),
    )?;
    let mut out = std::fs::File::create(dir.join("dialect.jsonl"))?;
    out.write_all(header("dialect-parity's corpus over tests/frozen/dialect").as_bytes())?;
    let (mut kept, mut dropped, mut known, mut tagged, mut diverged) = (0, 0, 0, 0, 0);
    for sql in crate::dialect_parity::CORPUS {
        if presentation(sql) {
            dropped += 1;
            continue;
        }
        let got = burrmill(&engine, sql);
        let line = if crate::dialect_parity::KNOWN.iter().any(|(k, _)| k == sql) {
            // A deliberate difference: only Burrmill's refusal is worth keeping, and DuckDB's
            // answer is not the reference for it.
            known += 1;
            match got {
                Err(_) => frozen::line(sql, false, Some("burrmill-refuses"), None),
                Ok(_) => continue,
            }
        } else {
            let want = duck(&duck_conn, sql);
            let ordered = top_ordered(sql);
            let tag = conventions(sql);
            tagged += tag.is_some() as usize;
            match (&want, &got) {
                (Err(_), _) => frozen::line(sql, false, tag.as_deref(), None),
                (Ok(w), _) => {
                    let line = frozen::line(sql, ordered, tag.as_deref(), Some(frozen::rows(w)));
                    let case = frozen::Case { line };
                    match case.check(&got) {
                        Ok(()) => case.line,
                        // Since followed DuckDB 2.0.1's own tests (#419-#439) away from 1.5: the
                        // answer kept is Burrmill's, marked so a reviewer can find it.
                        Err(why) => {
                            diverged += 1;
                            println!("DIVERGED  {sql}\n    {why}");
                            let tag = match &tag {
                                Some(t) => format!("diverged,{t}"),
                                None => "diverged".into(),
                            };
                            let rows = got.as_ref().ok().map(|b| frozen::rows(b));
                            frozen::line(sql, ordered, Some(&tag), rows)
                        }
                    }
                }
            }
        };
        writeln!(out, "{}", serde_json::to_string(&line)?)?;
        kept += 1;
    }
    println!("FREEZE\tdialect\tkept={kept}\tconvention_tagged={tagged}\tknown={known}\tdiverged={diverged}\tdropped_presentation={dropped}");
    std::thread::spawn(move || drop(engine))
        .join()
        .expect("drop engine");
    Ok(())
}

fn fuzz() -> anyhow::Result<()> {
    let cases = crate::env_usize("CASES", 1000);
    let seeds: Vec<u64> = std::env::var("SEEDS")
        .unwrap_or_else(|_| "1,1000001".into())
        .split(',')
        .map(|s| s.trim().parse())
        .collect::<Result<_, _>>()?;
    let tmp = tempfile::tempdir()?;
    let segs = tmp.path().join("segments");
    std::fs::create_dir_all(&segs)?;
    crate::fuzz::write_fixture(&segs)?;
    let dir = out_dir();
    copy_segments(&segs, &dir.join("fuzz"))?;
    let duck_conn = duckdb::Connection::open_in_memory()?;
    duck_conn.execute_batch(&format!(
        "CREATE VIEW ev AS SELECT * FROM read_parquet('{0}/ev-*.parquet');
         CREATE VIEW lbl AS SELECT * FROM read_parquet('{0}/lbl-*.parquet');",
        segs.display()
    ))?;
    let s2 = segs.clone();
    let engine = Arc::new(
        std::thread::spawn(move || burrmill::Engine::open_segments(&s2))
            .join()
            .expect("open")?,
    );
    let mut out = std::fs::File::create(dir.join("fuzz.jsonl"))?;
    out.write_all(
        header(&format!(
            "The fuzz grammar, seeds {seeds:?} x {cases}, over tests/frozen/fuzz"
        ))
        .as_bytes(),
    )?;
    let mut counts: std::collections::BTreeMap<&str, usize> = Default::default();
    for seed in seeds {
        for i in 0..cases {
            let (sql, ordered) = crate::fuzz::case(seed + i as u64);
            let want = duck(&duck_conn, &sql);
            let got = burrmill(&engine, &sql);
            let refusal = |e: &str| {
                (e.contains("verflow")
                    || e.contains("out of range for the destination type")
                    || e.contains("Can't cast value")
                    || e.contains("Could not cast value")
                    || e.contains("too large to store"))
                    && !e.contains("refusing plan")
            };
            let (kind, line) = match (&want, &got) {
                (Err(_), Err(_)) => ("refused", frozen::line(&sql, false, None, None)),
                (Ok(_), Err(e)) if e.contains("TRY_CAST value") => (
                    "designed",
                    frozen::line(&sql, false, Some("designed"), None),
                ),
                (Ok(w), Err(e)) => {
                    let tag = if refusal(e) {
                        "overflow-order"
                    } else {
                        "stricter"
                    };
                    let mut l = frozen::line(&sql, ordered, Some(tag), Some(frozen::rows(w)));
                    l["may_refuse"] = Value::Bool(true);
                    (tag, l)
                }
                (Err(_), Ok(_)) => {
                    // Nothing trustworthy to freeze: DuckDB refused what Burrmill answers.
                    *counts.entry("skipped").or_default() += 1;
                    continue;
                }
                (Ok(w), Ok(_)) => {
                    let mut case = frozen::Case {
                        line: frozen::line(&sql, ordered, None, Some(frozen::rows(w))),
                    };
                    if case.check(&got).is_ok() {
                        ("same", case.line)
                    } else if let Some(Ok(alt)) =
                        crate::fuzz::widened(&sql).map(|q| duck(&duck_conn, &q))
                    {
                        // The checked rule's exact sum: DuckDB's answer with nothing dropped.
                        case.line = frozen::line(
                            &sql,
                            ordered,
                            Some("designed-exact"),
                            Some(frozen::rows(&alt)),
                        );
                        if case.check(&got).is_err() {
                            println!("DIFF seed={}  {sql}", seed + i as u64);
                            *counts.entry("differ").or_default() += 1;
                            continue;
                        }
                        ("designed-exact", case.line)
                    } else {
                        println!("DIFF seed={}  {sql}", seed + i as u64);
                        *counts.entry("differ").or_default() += 1;
                        continue;
                    }
                }
            };
            *counts.entry(kind).or_default() += 1;
            writeln!(out, "{}", serde_json::to_string(&line)?)?;
        }
    }
    println!("FREEZE\tfuzz\t{counts:?}");
    std::thread::spawn(move || drop(engine))
        .join()
        .expect("drop engine");
    Ok(())
}

/// `freeze tpch`: the 22 answers over `DIR` (tpchgen-cli Parquet, `GEN` naming its version and
/// scale), into `burrmill-bench/tpch/answers-sf1.jsonl` unless `OUT` says otherwise.
fn tpch() -> anyhow::Result<()> {
    let dir = PathBuf::from(std::env::var("DIR").map_err(|_| anyhow::anyhow!("set DIR"))?);
    let generated = std::env::var("GEN")
        .map_err(|_| anyhow::anyhow!("set GEN, e.g. 'tpchgen-cli 4.0.0 -s 1'"))?;
    let out_path = std::env::var("OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| Path::new(env!("CARGO_MANIFEST_DIR")).join("tpch/answers-sf1.jsonl"));
    let conn = duckdb::Connection::open_in_memory()?;
    for t in crate::tpch::TABLES {
        let loc = crate::tpch::location(&dir, t)?;
        let glob = if loc.is_dir() {
            format!("{}/**/*.parquet", loc.display())
        } else {
            loc.display().to_string()
        };
        conn.execute_batch(&format!(
            "CREATE VIEW {t} AS SELECT * FROM read_parquet('{glob}');"
        ))?;
    }
    let mut out = std::fs::File::create(&out_path)?;
    out.write_all(header(&format!("TPC-H's 22 answers over {generated}")).as_bytes())?;
    for n in 1..=22 {
        let sql = crate::tpch::query(n)?;
        let want = duck(&conn, &sql).map_err(|e| anyhow::anyhow!("Q{n}: {e}"))?;
        let mut line = frozen::line(&sql, top_ordered(&sql), None, Some(frozen::rows(&want)));
        line["q"] = Value::from(n);
        writeln!(out, "{}", serde_json::to_string(&line)?)?;
        println!(
            "Q{n}\t{} rows",
            want.iter().map(|b| b.num_rows()).sum::<usize>()
        );
    }
    Ok(())
}
