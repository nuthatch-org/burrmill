//! `GROUP BY x, x - 1` under an `ORDER BY ... LIMIT` groups by `x` alone (#433, ClickBench Q36).

use burrmill::Engine;
use serde_json::{Value, json};

const T: &str = "(VALUES (CAST(5 AS INTEGER)), (5), (7), (NULL)) AS t(x)";

fn rows(sql: &str) -> Vec<Value> {
    let engine = Engine::open_empty().unwrap();
    let got = engine.sql(sql).unwrap_or_else(|e| panic!("{sql}\n{e}"));
    got.iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .collect()
}

/// The keys of each aggregate in the physical plan.
fn keys(sql: &str) -> String {
    let plan = rows(&format!("EXPLAIN {sql}"));
    let text = plan
        .iter()
        .find(|r| r["plan_type"] == json!("physical_plan"))
        .and_then(|r| r["plan"].as_str())
        .expect("a physical plan");
    text.lines()
        .filter_map(|l| l.split_once("gby=[")?.1.split_once("], aggr"))
        .map(|(k, _)| k.to_owned())
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn a_shifted_key_is_computed_from_the_groups() {
    let sql = format!(
        "SELECT x, x - 1 AS a, x + 2 AS b, count(*) AS c FROM {T} \
         GROUP BY x, x - 1, x + 2 ORDER BY c DESC, x LIMIT 10"
    );
    assert!(!keys(&sql).contains("checked_"), "{}", keys(&sql));
    let want = [
        json!({"x": 5, "a": 4, "b": 7, "c": 2}),
        json!({"x": 7, "a": 6, "b": 9, "c": 1}),
        json!({"x": null, "a": null, "b": null, "c": 1}),
    ];
    assert_eq!(rows(&sql), want);
}

#[test]
fn a_shifted_key_that_overflows_still_refuses() {
    let engine = Engine::open_empty().unwrap();
    let sql = "SELECT x, x - 1, count(*) FROM (SELECT CAST(column1 AS INTEGER) AS x \
               FROM (VALUES (-2147483648), (1), (1))) AS t GROUP BY x, x - 1 ORDER BY count(*) DESC LIMIT 1";
    let err = engine.sql(sql).expect_err("overflow").to_string();
    assert!(err.to_lowercase().contains("overflow"), "{err}");
}

#[test]
fn keys_stay_where_not_every_group_would_be_computed() {
    for tail in [
        "LIMIT 10",
        "ORDER BY x",
        "HAVING count(*) > 1 ORDER BY x LIMIT 10",
    ] {
        let sql = format!("SELECT x, x - 1, count(*) FROM {T} GROUP BY x, x - 1 {tail}");
        assert!(keys(&sql).contains("checked_sub"), "{tail}: {}", keys(&sql));
    }
}

#[test]
fn a_shift_of_a_column_that_is_not_a_key_stays() {
    let sql = format!("SELECT x - 1, count(*) FROM {T} GROUP BY x - 1 ORDER BY 2 DESC LIMIT 10");
    assert!(keys(&sql).contains("checked_sub"), "{}", keys(&sql));
}
