//! Unaliased column names and CSV text against DuckDB: the same query through `burrmill q` and
//! the `duckdb` CLI, headers and rows compared byte for byte. Skipped where `duckdb` is not on
//! PATH (CI does not install it).

use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

const QUERIES: &[&str] = &[
    "SELECT 1 + 2",
    "SELECT 1 - 2",
    "SELECT 2 * 3",
    "SELECT 7 / 2",
    "SELECT 7 % 2",
    "SELECT 7 // 2",
    "SELECT -5",
    "SELECT 2.5 + 1",
    "SELECT 'a' || 'b'",
    "SELECT 'it''s'",
    "SELECT NULL",
    "SELECT true",
    "SELECT false",
    "SELECT NOT (1 = 2)",
    "SELECT 1 = 1 AND 2 = 2",
    "SELECT 1 = 2 OR 3 = 3",
    "SELECT 5 > 2",
    "SELECT 5 <> 2",
    "SELECT 5 <= 2",
    "SELECT NULL IS NULL",
    "SELECT 1 IS NOT NULL",
    "SELECT 1 IN (1, 2, 3)",
    "SELECT 1 NOT IN (2, 3)",
    "SELECT 2 BETWEEN 1 AND 3",
    "SELECT 2 NOT BETWEEN 1 AND 3",
    "SELECT 'abc' LIKE 'a%'",
    "SELECT 'abc' ILIKE 'A%'",
    "SELECT 'abc' NOT LIKE 'b%'",
    "SELECT 1 IS DISTINCT FROM 2",
    "SELECT 1 IS NOT DISTINCT FROM 1",
    "SELECT abs(-5)",
    "SELECT ceil(1.2)",
    "SELECT floor(1.8)",
    "SELECT round(1.5)",
    "SELECT sqrt(9)",
    "SELECT pow(2, 3)",
    "SELECT concat('a', 'b')",
    "SELECT length('abc')",
    "SELECT lower('ABC')",
    "SELECT upper('abc')",
    "SELECT substr('abcdef', 2, 3)",
    "SELECT coalesce(NULL, 42)",
    "SELECT nullif(1, 2)",
    "SELECT greatest(1, 2, 3)",
    "SELECT least(1, 2, 3)",
    "SELECT CAST(1 AS BIGINT)",
    "SELECT CAST('42' AS INTEGER)",
    "SELECT CAST(1.5 AS DOUBLE)",
    "SELECT CAST('x' AS VARCHAR)",
    "SELECT CAST(1 AS DECIMAL(5, 2))",
    "SELECT date_trunc('month', DATE '2026-01-02')",
    "SELECT date_trunc('day', TIMESTAMP '2026-01-02 03:04:05')",
    "SELECT DATE '2026-01-02' + 1",
    "SELECT EXTRACT(year FROM DATE '2026-01-02')",
    "SELECT TIMESTAMP '2026-01-02 03:04:05'",
    "SELECT TIME '03:04:05.1'",
    "SELECT INTERVAL '1 day'",
    "SELECT to_timestamp(1700000000)",
    "SELECT CASE WHEN 1 = 1 THEN 'a' ELSE 'b' END",
    "SELECT string_agg(g, ',' ORDER BY v) FROM s",
    "SELECT sum(v) FROM s",
    "SELECT avg(v) FROM s",
    "SELECT count(*) FROM s",
    "SELECT min(g) FROM s",
    "SELECT max(v) FROM s",
    "SELECT count(DISTINCT g) FROM s",
    "SELECT g, v FROM s ORDER BY v",
    "SELECT row_number() OVER (ORDER BY v) FROM s ORDER BY v",
    "SELECT sum(v) OVER (ORDER BY v) FROM s ORDER BY v",
    "SELECT v + 1 FROM s ORDER BY v",
    "SELECT lower(g) FROM s ORDER BY g",
];

fn fixture(path: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "c"])) as _,
            Arc::new(Int64Array::from(vec![2, 1, 3])) as _,
        ],
    )
    .unwrap();
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

#[test]
fn unaliased_headers_and_csv_text_match_duckdb() {
    let t = tempfile::tempdir().unwrap();
    let pq = t.path().join("s.parquet");
    fixture(&pq);
    let quoted = pq.display().to_string().replace('\'', "''");
    let bin = env!("CARGO_BIN_EXE_burrmill");
    let mut diffs = Vec::new();
    let mut compared = 0;
    for sql in QUERIES {
        let script = format!(
            "CREATE VIEW s AS SELECT * FROM read_parquet('{quoted}');\n{sql};"
        );
        let duck = match Command::new("duckdb")
            .args(["--csv", "-bail", "-init", "/dev/null", "-c", &script])
            .env("TZ", "UTC")
            .output()
        {
            Ok(o) => o,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                eprintln!("skipped: duckdb not on PATH");
                return;
            }
            Err(e) => panic!("duckdb: {e}"),
        };
        if !duck.status.success() {
            diffs.push(format!(
                "{sql}\n  duckdb failed: {}",
                String::from_utf8_lossy(&duck.stderr).trim()
            ));
            continue;
        }
        let named = format!("s={}", pq.display());
        let burr = Command::new(bin)
            .args(["q", sql, &named])
            .env("TZ", "UTC")
            .output()
            .unwrap();
        let want = String::from_utf8_lossy(&duck.stdout).into_owned();
        let got = String::from_utf8_lossy(&burr.stdout).into_owned();
        compared += 1;
        if !burr.status.success() || got != want {
            diffs.push(format!(
                "{sql}\n  duckdb   {want:?}\n  burrmill {got:?}\n  stderr   {}",
                String::from_utf8_lossy(&burr.stderr).trim()
            ));
        }
    }
    assert!(compared >= 50, "only {compared} statements compared");
    assert!(diffs.is_empty(), "{} differences:\n{}", diffs.len(), diffs.join("\n"));
}
