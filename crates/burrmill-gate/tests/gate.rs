//! The gate's decisions, and the committed inputs' answers against the committed reference: the
//! part of `burrmill-gate check` that needs neither valgrind nor DuckDB.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{ArrayRef, Decimal128Array, Float64Array, Int32Array, Int64Array};
use arrow::record_batch::RecordBatch;
use burrmill_gate::{Measured, answer_checksum, failures, median, outliers, queries, tables};

fn bench() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../bench")
}

fn measured(instructions: u64, allocations: u64) -> Measured {
    Measured {
        instructions,
        allocations,
        answer: "a".into(),
    }
}

#[test]
fn instructions_may_rise_three_percent_and_allocations_not_at_all() {
    let base = measured(1000, 50);
    assert!(failures(&measured(1030, 50), Some(&base), "a").is_empty());
    assert!(failures(&measured(10, 1), Some(&base), "a").is_empty());
    let over = failures(&measured(1031, 50), Some(&base), "a");
    assert!(
        over.len() == 1 && over[0].starts_with("instructions rose"),
        "{over:?}"
    );
    let over = failures(&measured(1000, 51), Some(&base), "a");
    assert_eq!(over, ["allocations rose from 50 to 51"]);
}

#[test]
fn a_wrong_answer_or_a_missing_baseline_fails() {
    let base = measured(1000, 50);
    let wrong = failures(&base, Some(&base), "b");
    assert!(
        wrong.len() == 1 && wrong[0].starts_with("wrong answer"),
        "{wrong:?}"
    );
    assert_eq!(failures(&base, None, "a"), ["no baseline"]);
}

fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
    RecordBatch::try_from_iter(
        columns
            .into_iter()
            .enumerate()
            .map(|(i, c)| (format!("c{i}"), c)),
    )
    .unwrap()
}

#[test]
fn a_checksum_reads_values_not_types_and_not_batching() {
    let sum = |b: &[RecordBatch]| answer_checksum(b).unwrap();
    let narrow = batch(vec![Arc::new(Int32Array::from(vec![Some(7), None]))]);
    let wide = [
        batch(vec![Arc::new(Int64Array::from(vec![7]))]),
        batch(vec![Arc::new(Int64Array::from(vec![None::<i64>]))]),
    ];
    assert_eq!(sum(std::slice::from_ref(&narrow)), sum(&wide));
    let decimal = |v: i128, scale| {
        batch(vec![Arc::new(
            Decimal128Array::from(vec![v])
                .with_precision_and_scale(38, scale)
                .unwrap(),
        )])
    };
    assert_eq!(sum(&[decimal(1500, 3)]), sum(&[decimal(15, 1)]));
    assert_ne!(sum(&[decimal(150, 0)]), sum(&[decimal(15, 0)]));
    let float = |v: f64| batch(vec![Arc::new(Float64Array::from(vec![v]))]);
    assert_eq!(sum(&[float(0.1 + 0.2)]), sum(&[float(0.3)]));
    assert_ne!(sum(&[float(0.3001)]), sum(&[float(0.3)]));
    assert_ne!(
        sum(std::slice::from_ref(&narrow)),
        sum(&[narrow.slice(0, 1)])
    );
}

#[test]
fn outliers_are_named_by_run() {
    let runs = [10.0, 10.1, 9.9, 10.0, 30.0];
    let out = outliers(&runs);
    assert_eq!(out.len(), 1);
    assert_eq!((out[0].0, out[0].1), (5, 30.0));
    assert_eq!(median(&runs), 10.0);
    assert_eq!(median(&[1.0, 2.0]), 1.5);
}

#[test]
fn every_fixed_query_answers_as_the_reference_does() {
    let bench = bench();
    let reference: serde_json::Value =
        serde_json::from_slice(&std::fs::read(bench.join("reference.json")).unwrap()).unwrap();
    let mut builder = burrmill::Engine::builder();
    for (name, path) in tables(&bench.join("data")).unwrap() {
        builder = builder.parquet(&path, &name);
    }
    let engine = builder.open().unwrap();
    let queries = queries(&bench.join("queries")).unwrap();
    assert_eq!(
        reference["answers"].as_object().unwrap().len(),
        queries.len(),
        "the reference and bench/queries differ"
    );
    for q in queries {
        let answer = answer_checksum(&engine.sql(&q.sql).unwrap()).unwrap();
        assert_eq!(
            Some(answer.as_str()),
            reference["answers"][&q.id].as_str(),
            "{}",
            q.id
        );
    }
}
