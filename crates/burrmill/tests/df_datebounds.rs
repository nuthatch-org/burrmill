//! `d < date '1994-01-01' + interval '1' year` compares dates, not a cast of every date to
//! nanoseconds (`df/datebounds.rs`), and still answers as the cast did.

use std::sync::Arc;

use arrow::array::Date32Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;

/// 1993-12-30 is day 8764 since the epoch; `days` holds one row per day for 8 days from it.
const FIRST: i32 = 8764;

fn engine(dir: &std::path::Path) -> Engine {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 2,
        spill: None,
    })
    .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Date32, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Date32Array::from_iter_values(FIRST..FIRST + 8))],
    )
    .unwrap();
    let file = dir.join(format!("days-{:064x}.parquet", 0));
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&file).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&file).unwrap().len();
    e.register_facts("days", &[], vec![(file, len)], &[], (None, None))
        .unwrap();
    e
}

fn answer(e: &Engine, sql: &str) -> Vec<String> {
    e.sql(sql)
        .unwrap_or_else(|err| panic!("{sql}\n{err}"))
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .map(|r| r.to_string())
        .collect()
}

const YEAR: &str = "select count(*) as n from days where d >= date '1993-12-31' \
                    and d < date '1993-01-01' + interval '1' year + interval '1' day";

#[test]
fn a_whole_day_bound_compares_dates_and_not_casts() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    // 1993-12-31 and 1994-01-01 are in range; the upper bound is 1994-01-02 (exclusive).
    assert_eq!(answer(&e, YEAR), answer(&e, "select 2 as n"));
    let plan = answer(&e, &format!("explain {YEAR}")).join("");
    assert!(
        !plan.contains("CAST(") && !plan.contains("Timestamp(ns)"),
        "the date was cast to nanoseconds: {plan}"
    );
}

#[test]
fn a_bound_inside_a_day_is_still_a_timestamp() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    // 1994-01-01 00:00 is below the bound at noon, 1994-01-02 is not.
    let sql = "select count(*) as n from days where d >= date '1994-01-01' \
               and d < timestamp '1994-01-01 12:00:00'";
    assert_eq!(answer(&e, sql), answer(&e, "select 1 as n"));
}

#[test]
fn the_other_comparisons_agree_with_the_cast() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    for (op, expect) in [
        ("<", 3),
        ("<=", 4),
        (">", 4),
        (">=", 5),
        ("=", 1),
        ("<>", 7),
    ] {
        let sql = format!(
            "select count(*) as n from days where d {op} date '1993-01-01' + interval '1' year + interval '1' day"
        );
        let one = answer(&e, &format!("select {expect} as n"));
        assert_eq!(answer(&e, &sql), one, "{op}");
    }
}
