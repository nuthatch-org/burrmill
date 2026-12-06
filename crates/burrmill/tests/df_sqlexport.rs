//! Two small fixes from test/sql/sql_export (#428): a grouping set holding an expression keeps its
//! `__grouping_id` through the rules that rewrite the expression, and a constant RANGE offset is
//! folded before the frame is bound.

use burrmill::Engine;
use serde_json::{Value, json};

fn rows(sql: &str) -> Vec<Value> {
    let engine = Engine::open_empty().unwrap();
    let got = engine.sql(sql).unwrap_or_else(|e| panic!("{sql}\n{e}"));
    got.iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .collect()
}

#[test]
fn a_grouping_set_of_expressions_has_its_grouping_id() {
    let sql = "SELECT grouping(1 + 1, 2 + 0) AS g, count(*) AS c FROM (VALUES (1), (2)) AS t(x) \
               GROUP BY GROUPING SETS ((1 + 1), (2 + 0), ()) ORDER BY ALL";
    let got: Vec<_> = rows(sql)
        .iter()
        .map(|r| (r["g"].clone(), r["c"].clone()))
        .collect();
    assert_eq!(
        got,
        [(1, 2), (2, 2), (3, 2)].map(|(g, c)| (json!(g), json!(c)))
    );
    let sql = "SELECT x, grouping(x) AS g, count(*) AS c FROM (VALUES (1), (2)) AS t(x) \
               GROUP BY GROUPING SETS ((x), (x + 0)) ORDER BY ALL";
    assert_eq!(rows(sql).len(), 4, "{sql}");
}

#[test]
fn a_constant_range_offset_is_folded_before_the_frame_is_bound() {
    let sql = "SELECT x, sum(x) OVER (ORDER BY x RANGE BETWEEN 1 + 1 PRECEDING AND CURRENT ROW) AS s \
               FROM (VALUES (1), (2), (4)) AS t(x) ORDER BY x";
    let got: Vec<_> = rows(sql).iter().map(|r| r["s"].clone()).collect();
    assert_eq!(got, ["1", "3", "6"].map(|s| json!(s)));
}
