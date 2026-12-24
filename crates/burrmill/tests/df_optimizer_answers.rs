//! Answers the optimizer must not change (test/sql/optimizer): a constant moved out of range, a
//! narrowing CAST or TRY_CAST, and the order of a ROLLUP over a join.

use std::sync::Arc;

use arrow::array::{ArrayRef, Decimal128Array, Int64Array, TimestampMicrosecondArray};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;
use serde_json::{Value, json};

fn rows(sql: &str) -> Vec<Value> {
    let engine = Engine::open_empty().unwrap();
    let got = engine.sql(sql).unwrap_or_else(|e| panic!("{sql}\n{e}"));
    got.iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .collect()
}

fn firsts(sql: &str) -> Vec<Value> {
    rows(sql)
        .into_iter()
        .map(|r| r.as_object().unwrap().values().next().unwrap().clone())
        .collect()
}

#[test]
fn a_moved_constant_out_of_range_decides_equality_and_inequality_only() {
    let v = "(VALUES (0), (2), (-2), (2147483647), (-2147483647), (NULL)) AS t(v)";
    let count = |op: &str| {
        firsts(&format!(
            "SELECT count(*) FROM {v} WHERE v * (-1)::INTEGER {op} (-2147483648)::INTEGER"
        ))[0]
            .clone()
    };
    assert_eq!(count("="), json!(0));
    assert_eq!(count("<>"), json!(5));
    assert_eq!(count("<"), json!(0));
    assert_eq!(count(">"), json!(5));
    assert_eq!(count("IS DISTINCT FROM"), json!(6));
    assert_eq!(count("IS NOT DISTINCT FROM"), json!(0));
}

#[test]
fn a_narrowing_try_cast_is_not_peeled_off_a_comparison() {
    let t = "(VALUES (51), (127), (128), (200), (300), (-200)) AS t(a)";
    let list = |p: &str| Value::Array(firsts(&format!("SELECT a FROM {t} WHERE {p} ORDER BY a")));
    assert_eq!(list("TRY_CAST(a AS TINYINT) > 50"), json!([51, 127]));
    assert_eq!(
        list("TRY_CAST(a AS UTINYINT) > 50"),
        json!([51, 127, 128, 200])
    );
    assert_eq!(
        list("TRY_CAST(a AS TINYINT) IN (51, 127, 128)"),
        json!([51, 127])
    );
    assert_eq!(
        list("TRY_CAST(a AS BIGINT) > 50"),
        json!([51, 127, 128, 200, 300])
    );
}

#[test]
fn a_rollup_over_a_join_sorts_its_null_keys_last() {
    let sql = "SELECT a, b, c FROM (VALUES (1, 1)) AS t1(a, b) JOIN (VALUES (1)) AS t2(c) ON a = c \
               GROUP BY ROLLUP (a, b, c) ORDER BY 1, 2, 3";
    let got: Vec<_> = rows(sql)
        .into_iter()
        .map(|r| (r["a"].clone(), r["b"].clone(), r["c"].clone()))
        .collect();
    assert_eq!(
        got,
        [
            (json!(1), json!(1), json!(1)),
            (json!(1), json!(1), Value::Null),
            (json!(1), Value::Null, Value::Null),
            (Value::Null, Value::Null, Value::Null),
        ]
    );
}

#[test]
fn a_parenthesized_list_beside_grouping_sets_is_refused() {
    let engine = Engine::open_empty().unwrap();
    let sql = "SELECT a, b FROM (VALUES (1, 1)) AS t(a, b) GROUP BY GROUPING SETS (a, b), (a, b)";
    assert!(engine.sql(sql).is_err());
}

/// `t(x BIGINT, d DECIMAL(10,4))` in a Parquet file, so the reader's own rewrite is met too.
fn overflowing(dir: &std::path::Path) -> Engine {
    let batch = RecordBatch::try_from_iter([
        (
            "x",
            Arc::new(Int64Array::from(vec![5, 999_999_999_999])) as ArrayRef,
        ),
        (
            "d",
            Arc::new(
                Decimal128Array::from(vec![31_259, 10_000])
                    .with_precision_and_scale(10, 4)
                    .unwrap(),
            ),
        ),
    ])
    .unwrap();
    parquet_table(dir, batch)
}

/// `batch` as the table `t`, in a Parquet file.
fn parquet_table(dir: &std::path::Path, batch: RecordBatch) -> Engine {
    let file = dir.join(format!("t-{:064x}.parquet", 0));
    let out = std::fs::File::create(&file).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(out, batch.schema(), None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&file).unwrap().len();
    let mut e = Engine::open_empty().unwrap();
    e.register_facts("t", &[], vec![(file, len)], &[], (None, None))
        .unwrap();
    e
}

fn column_of(e: &Engine, sql: &str, name: &str) -> Vec<Value> {
    e.sql(sql)
        .unwrap_or_else(|err| panic!("{sql}\n{err}"))
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .map(|r| r[name].clone())
        .collect()
}

fn column(e: &Engine, sql: &str) -> Vec<Value> {
    e.sql(sql)
        .unwrap_or_else(|err| panic!("{sql}\n{err}"))
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .map(|r| r.as_object().unwrap().values().next().unwrap().clone())
        .collect()
}

/// DuckDB 2.0.1 refuses each of these: the cast does not hold 999999999999.
#[test]
fn a_compared_cast_still_refuses_what_it_does_not_hold() {
    let dir = tempfile::tempdir().unwrap();
    let e = overflowing(dir.path());
    for p in [
        "CAST(x AS DECIMAL(10,2)) > 4",
        "x::DECIMAL(10,2) = 5",
        "CAST(x AS INTEGER) = 5",
        "CAST(x AS SMALLINT) < 100",
        "CAST(x AS TINYINT) > 4",
        "CAST(x AS UINTEGER) <> 5",
        "4 < CAST(x AS INTEGER)",
        "CAST(x AS INTEGER) IN (5, 6, 7, 8, 9)",
        "CAST(x AS INTEGER) BETWEEN 4 AND 10",
        "CAST(CAST(x AS INTEGER) AS BIGINT) = 5",
    ] {
        let sql = format!("SELECT x FROM t WHERE {p}");
        assert!(e.sql(&sql).is_err(), "{sql} answered");
    }
    let through = "SELECT c FROM (SELECT CAST(x AS INTEGER) AS c FROM t) AS s WHERE c = 5";
    assert!(e.sql(through).is_err(), "{through} answered");
}

/// The expected values are DuckDB 2.0.1's.
#[test]
fn a_compared_cast_compares_the_value_it_gives() {
    let dir = tempfile::tempdir().unwrap();
    let e = overflowing(dir.path());
    let count = |p: &str| column(&e, &format!("SELECT count(*) FROM t WHERE {p}"))[0].clone();
    for (p, expect) in [
        ("CAST(d AS DECIMAL(10,2)) = 3.13", 1),
        ("CAST(d AS DECIMAL(10,2)) <> 3.13", 1),
        ("CAST(d AS DECIMAL(10,2)) >= 3.13", 1),
        ("CAST(d AS DECIMAL(10,2)) IN (3.13, 7.00)", 1),
        ("d::DECIMAL(10,0) = 3", 1),
        ("CAST(d AS INTEGER) = 3", 1),
        ("CAST(d AS INTEGER) > 3", 0),
        ("CAST(CAST(d AS DECIMAL(10,2)) AS DECIMAL(20,2)) = 3.13", 1),
        ("TRY_CAST(d AS DECIMAL(10,2)) = 3.13", 1),
        ("TRY_CAST(x AS DECIMAL(10,2)) > 4", 1),
        ("TRY_CAST(x AS INTEGER) = 5", 1),
        ("TRY_CAST(x AS INTEGER) <> 5", 0),
        ("TRY_CAST(x AS INTEGER) IN (5, 6, 7, 8, 9)", 1),
    ] {
        assert_eq!(count(p), json!(expect), "{p}");
    }
    for sql in [
        "SELECT count(*) FROM (SELECT CAST(d AS DECIMAL(10,2)) AS c FROM t) AS s WHERE c = 3.13",
        "SELECT count(*) FILTER (WHERE CAST(d AS DECIMAL(10,2)) = 3.13) FROM t",
    ] {
        assert_eq!(column(&e, sql), [json!(1)], "{sql}");
    }
}

/// The expected values are DuckDB 2.0.1's. A constant finer than the cast's unit, and a zone the
/// timestamp is read in, must not be lost when the comparison is rewritten.
#[test]
fn a_compared_timestamp_cast_keeps_its_unit_and_zone() {
    let dir = tempfile::tempdir().unwrap();
    // 2024-01-01 00:00:00, and 1.5 ms after it.
    let batch = RecordBatch::try_from_iter([(
        "ts",
        Arc::new(TimestampMicrosecondArray::from(vec![
            1_704_067_200_000_000,
            1_704_067_200_001_500,
        ])) as ArrayRef,
    )])
    .unwrap();
    let e = parquet_table(dir.path(), batch);
    let count = |p: &str| column(&e, &format!("SELECT count(*) FROM t WHERE {p}"))[0].clone();
    let at = |frac: &str| format!("TIMESTAMP '2024-01-01 00:00:00{frac}'");
    for (p, expect) in [
        (format!("CAST(ts AS TIMESTAMP(0)) = {}", at(".000001")), 0),
        (
            format!("TRY_CAST(ts AS TIMESTAMP(0)) = {}", at(".000001")),
            0,
        ),
        (
            format!("CAST(ts AS TIMESTAMP(0)) IN ({})", at(".000001")),
            0,
        ),
        (format!("CAST(ts AS TIMESTAMP(0)) >= {}", at(".000001")), 0),
        (format!("CAST(ts AS TIMESTAMP(3)) = {}", at(".0015")), 0),
        (format!("CAST(ts AS TIMESTAMP(0)) = {}", at("")), 2),
        (
            "ts AT TIME ZONE 'America/New_York' = TIMESTAMPTZ '2024-01-01 05:00:00+00'".to_owned(),
            1,
        ),
    ] {
        assert_eq!(count(&p), json!(expect), "{p}");
    }
    // An ordinary time range keeps its column bare, so row groups are still skipped by it.
    let plan = format!(
        "EXPLAIN SELECT count(*) FROM t WHERE ts < {}",
        at(".000001")
    );
    let plan = format!("{:?}", column_of(&e, &plan, "plan"));
    assert!(plan.contains("ts < TimestampMicrosecond"), "{plan}");
    assert!(!plan.contains("burrmill_kept_cast"), "{plan}");
}

/// Each planned before casts were kept: `DISTINCT ON` matches a key that is a cast, a subquery
/// is decorrelated past a cast of a column only, and a join key is a column beside its input's.
#[test]
fn a_kept_cast_still_plans_where_a_cast_did() {
    let dir = tempfile::tempdir().unwrap();
    let e = overflowing(dir.path());
    let distinct = "SELECT DISTINCT ON (CAST(d AS DECIMAL(10,2))) x, CAST(d AS DECIMAL(10,2)) \
                    FROM t ORDER BY CAST(d AS DECIMAL(10,2)), x";
    assert_eq!(column(&e, distinct), [json!(999_999_999_999_i64), json!(5)]);
    let correlated = "SELECT (SELECT count(*) FROM t AS b \
                              WHERE CAST(b.d AS INTEGER) = CAST(a.d AS INTEGER)) \
                      FROM t AS a ORDER BY a.d";
    assert_eq!(column(&e, correlated), [json!(1), json!(1)]);
    let joined = "SELECT count(*) FROM t AS a JOIN t AS b \
                  ON TRY_CAST(a.d AS INTEGER) = TRY_CAST(b.d AS INTEGER)";
    assert_eq!(column(&e, joined), [json!(2)]);
    // An outer column beside a constant is still compared as cast.
    let outer = "SELECT count(*) FROM t AS a WHERE EXISTS \
                 (SELECT 1 FROM t AS b WHERE b.x = a.x AND CAST(a.d AS DECIMAL(10,2)) = 3.13)";
    assert_eq!(column(&e, outer), [json!(1)]);
}
