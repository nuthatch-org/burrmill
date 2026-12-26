//! Differential checks for partitioned `COUNT(DISTINCT)`: answers match the stock accumulator
//! path (`BURRMILL_PARTITIONED_DISTINCT=0`) at several thread counts.

use std::path::PathBuf;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;

fn build_file(dir: &std::path::Path) -> (PathBuf, u64) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int64, true),
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    let n = 2000i64;
    let g: Vec<i64> = (0..n).map(|i| i % 17).collect();
    let k: Vec<i64> = (0..n).map(|i| (i * 31 % 113) - 50).collect();
    let s: Vec<Option<&str>> = (0..n)
        .map(|i| {
            if i % 19 == 0 {
                None
            } else {
                Some(match i % 5 {
                    0 => "aa",
                    1 => "prefix_a",
                    2 => "prefix_b",
                    3 => "β",
                    _ => "",
                })
            }
        })
        .collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(g)) as ArrayRef,
            Arc::new(Int64Array::from(k)) as ArrayRef,
            Arc::new(StringArray::from(s)) as ArrayRef,
        ],
    )
    .unwrap();
    let path = dir.join("t.parquet");
    let f = std::fs::File::create(&path).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    (path, len)
}

fn engine(threads: usize, file: (PathBuf, u64), partitioned: bool) -> Engine {
    unsafe {
        std::env::set_var(
            "BURRMILL_PARTITIONED_DISTINCT",
            if partitioned { "1" } else { "0" },
        );
    }
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads,
        spill: None,
    })
    .unwrap();
    e.set_small_statement_bytes(0);
    e.register_facts("t", &[], vec![file], &[], (None, None))
        .unwrap();
    e
}

fn cell(c: &ArrayRef, i: usize) -> String {
    if c.is_null(i) {
        return "NULL".into();
    }
    match c.data_type() {
        DataType::Int64 => c
            .as_primitive::<arrow::datatypes::Int64Type>()
            .value(i)
            .to_string(),
        DataType::Utf8 => c.as_string::<i32>().value(i).to_string(),
        t => panic!("unexpected {t}"),
    }
}

fn rows(e: &Engine, sql: &str) -> Vec<Vec<String>> {
    let batches = e.sql(sql).expect(sql);
    let mut out = Vec::new();
    for b in batches {
        for r in 0..b.num_rows() {
            out.push(b.columns().iter().map(|c| cell(c, r)).collect());
        }
    }
    out.sort();
    out
}

/// Queries shaped so `DistinctSplit` does not apply (FILTER on distinct and/or multiple
/// distinct counts), exercising the partitioned grouped/scalar accumulators directly.
const QUERIES: &[&str] = &[
    "SELECT count(DISTINCT k) FILTER (WHERE k IS NOT NULL), count(*) FROM t",
    "SELECT g, count(DISTINCT k) FILTER (WHERE k > -50), count(*) AS c FROM t GROUP BY g ORDER BY g",
    "SELECT g, count(DISTINCT s) FILTER (WHERE s IS NOT NULL), count(*) AS c FROM t GROUP BY g ORDER BY g",
    "SELECT count(DISTINCT k) FILTER (WHERE g % 2 = 0), count(DISTINCT s) FILTER (WHERE s IS NOT NULL AND s <> '') FROM t",
];

fn plan(e: &Engine, sql: &str) -> String {
    let batches = e.sql(&format!("EXPLAIN {sql}")).expect(sql);
    arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string()
}

fn assert_partitioned_distinct_path(e: &Engine, sql: &str) {
    let p = plan(e, sql);
    assert!(
        !p.contains("__distinct"),
        "DistinctSplit should not apply for partitioned distinct differential:\n{p}"
    );
}

/// Hand timing for the brief: cold single query, debug profile; treat as relative only.
#[test]
fn microbench_grouped_count_distinct() {
    let tmp = tempfile::tempdir().unwrap();
    let file = build_file(tmp.path());
    let sql = "SELECT g, count(DISTINCT k) FILTER (WHERE k IS NOT NULL) AS n, \
               count(DISTINCT s) FILTER (WHERE s IS NOT NULL) AS t, count(*) AS c \
               FROM t GROUP BY g ORDER BY g";
    for (name, on) in [("stock", false), ("partitioned", true)] {
        let e = engine(8, file.clone(), on);
        let start = std::time::Instant::now();
        for _ in 0..20 {
            let _ = rows(&e, sql);
        }
        eprintln!(
            "{name} grouped count distinct x20 @8 threads: {} ms",
            start.elapsed().as_millis()
        );
    }
}

#[test]
fn partitioned_distinct_matches_stock_accumulator() {
    let tmp = tempfile::tempdir().unwrap();
    let file = build_file(tmp.path());
    for threads in [1usize, 8] {
        let stock = engine(threads, file.clone(), false);
        let part = engine(threads, file.clone(), true);
        for sql in QUERIES {
            assert_partitioned_distinct_path(&part, sql);
            assert_eq!(
                rows(&stock, sql),
                rows(&part, sql),
                "{sql} at {threads} threads"
            );
        }
    }
}
