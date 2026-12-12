//! Answers the optimizer must not change (test/sql/optimizer): a constant moved out of range, a
//! narrowing TRY_CAST, and the order of a ROLLUP over a join.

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
