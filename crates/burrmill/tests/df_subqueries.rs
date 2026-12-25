//! Scalar subqueries that find no row.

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
fn an_empty_scalar_subquery_is_null_even_over_a_non_nullable_column() {
    assert_eq!(
        rows(
            "WITH s AS (SELECT true AS p WHERE false) SELECT coalesce((SELECT p FROM s), false) AS x"
        ),
        vec![json!({"x": false})]
    );
    assert_eq!(
        rows(
            "WITH s AS (SELECT true AS p WHERE false), n AS (SELECT CAST(NULL AS BOOLEAN) AS q) \
              SELECT (SELECT p FROM s) IS NULL AS x, (SELECT p FROM s), (SELECT q FROM n)"
        ),
        vec![json!({"x": true, "p": null, "q": null})]
    );
    let sql = "WITH a(v) AS (VALUES (1)), \
               s AS (SELECT coalesce((SELECT true FROM a WHERE v > 5 ORDER BY v DESC LIMIT 1), false) AS p \
                     WHERE EXISTS (SELECT 1 FROM a WHERE v > 5)) \
               SELECT coalesce((SELECT p FROM s), false) AS x, coalesce((SELECT true FROM a WHERE v > 5), false) AS y";
    assert_eq!(rows(sql), vec![json!({"x": false, "y": false})]);
}

const POOLS: &str = "WITH pool(id, liquidity) AS (VALUES ('0xaaa', 5), ('0xbbb', 6), ('0xbbb', 8)), \
                     swap(id, pool) AS (VALUES ('s1', '0xaaa'), ('s2', '0xaaa'), ('s3', '0xaaa'), ('s4', '0xbbb'), ('s5', '0xccc'))";

/// A to-one lookup, as nuthatch's GraphQL compiles a relation: not aggregated, one row or none.
#[test]
fn a_correlated_lookup_that_is_not_aggregated_takes_its_one_row() {
    assert_eq!(
        rows(&format!(
            "{POOLS} SELECT c.id, (SELECT p.liquidity FROM pool p WHERE p.id = c.pool) AS l \
             FROM swap c WHERE c.pool <> '0xbbb' ORDER BY 1"
        )),
        vec![
            json!({"id": "s1", "l": 5}),
            json!({"id": "s2", "l": 5}),
            json!({"id": "s3", "l": 5}),
            json!({"id": "s5", "l": null}),
        ]
    );
    let nested = format!(
        "{POOLS} SELECT b.id, coalesce((SELECT to_json(list(t.s)) FROM (SELECT struct_pack(\"id\" := c.id, \
         \"pool\" := (SELECT struct_pack(\"id\" := p.id, \"liquidity\" := p.liquidity) FROM pool p WHERE p.id = c.pool)) AS s \
         FROM swap c WHERE c.pool = b.id ORDER BY c.id LIMIT 1 OFFSET 1) t), '[]') AS l FROM pool b WHERE b.id = '0xaaa'"
    );
    assert_eq!(
        rows(&nested),
        vec![
            json!({"id": "0xaaa", "l": "[{\"id\":\"s2\",\"pool\":{\"id\":\"0xaaa\",\"liquidity\":5}}]"})
        ]
    );
}

#[test]
fn a_lookup_finding_two_rows_fails_as_duckdb_does() {
    let sql = format!(
        "{POOLS} SELECT c.id, (SELECT p.liquidity FROM pool p WHERE p.id = c.pool) AS l FROM swap c"
    );
    let e = Engine::open_empty()
        .unwrap()
        .sql(&sql)
        .expect_err("0xbbb has two rows")
        .to_string();
    assert!(
        e.contains("More than one row returned by a subquery"),
        "{e}"
    );
}

const QUALIFIED: &str = "WITH t(id) AS (VALUES (1), (2), (3), (4), (5), (6)), \
     u(k, i) AS (VALUES (1, 10), (1, 20), (2, 30), (2, NULL), (3, 5), (4, 1)) ";

/// A window over a correlated filter ran over every key's rows at once, so `row_number() = 1`
/// kept one row of the whole relation and the other outer rows read NULL. Answers are DuckDB
/// 2.0.1's.
#[test]
fn a_window_in_a_correlated_subquery_ranks_each_outer_rows_matches() {
    let answer = |sql: &str| -> Vec<Value> { rows(&format!("{QUALIFIED}{sql}")) };
    let pairs = |x: [Option<i64>; 6]| -> Vec<Value> {
        (1..)
            .zip(x)
            .map(|(id, x)| json!({"id": id, "x": x}))
            .collect()
    };
    assert_eq!(
        answer(
            "SELECT id, (SELECT i FROM u WHERE u.k = t.id QUALIFY row_number() OVER (ORDER BY i) = 1) x \
             FROM t ORDER BY id"
        ),
        pairs([Some(10), Some(30), Some(5), Some(1), None, None])
    );
    assert_eq!(
        answer(
            "SELECT id, (SELECT i FROM u WHERE u.k = t.id \
             QUALIFY row_number() OVER (ORDER BY i DESC NULLS LAST) = 2) x FROM t ORDER BY id"
        ),
        pairs([Some(10), None, None, None, None, None])
    );
    assert_eq!(
        answer(
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.id \
             QUALIFY row_number() OVER (ORDER BY i) = 2) ORDER BY id"
        ),
        vec![json!({"id": 1}), json!({"id": 2})]
    );
    assert_eq!(
        answer(
            "SELECT id FROM t WHERE id * 10 IN (SELECT i FROM u WHERE u.k = t.id \
             QUALIFY rank() OVER (ORDER BY i) = 1) ORDER BY id"
        ),
        vec![json!({"id": 1})]
    );
    assert_eq!(
        answer(
            "SELECT id, (SELECT sum(i) OVER () FROM u WHERE u.k = t.id QUALIFY row_number() OVER (ORDER BY i) = 1) x FROM t ORDER BY id"
        )
        .iter()
        .map(|r| r["x"].to_string().replace('"', ""))
        .collect::<Vec<_>>(),
        ["30", "30", "5", "1", "null", "null"]
    );
    assert_eq!(
        answer(
            "SELECT t.id, x.i, x.n FROM t, LATERAL (SELECT i, count(*) OVER () n FROM u \
             WHERE u.k = t.id) x ORDER BY 1, 2"
        ),
        [
            (1, Some(10), 2),
            (1, Some(20), 2),
            (2, Some(30), 2),
            (2, None, 2),
            (3, Some(5), 1),
            (4, Some(1), 1)
        ]
        .iter()
        .map(|(id, i, n)| json!({"id": id, "i": i, "n": n}))
        .collect::<Vec<_>>()
    );
}

/// A window whose rows cannot be split by the correlation is refused, not answered over all rows.
#[test]
fn a_window_over_a_correlation_that_does_not_partition_it_is_refused() {
    for sql in [
        "SELECT id, (SELECT i FROM u WHERE u.k < t.id QUALIFY row_number() OVER (ORDER BY i) = 1) x FROM t",
        "SELECT id, (SELECT count(*) OVER () FROM u WHERE u.k = t.id GROUP BY i ORDER BY 1 LIMIT 1) x FROM t",
        "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.id OR u.i = t.id \
         QUALIFY row_number() OVER (ORDER BY i) = 2)",
    ] {
        let got = Engine::open_empty()
            .unwrap()
            .sql(&format!("{QUALIFIED}{sql}"));
        let e = got.expect_err(sql).to_string();
        assert!(
            e.contains("window function in a correlated subquery"),
            "{sql}: {e}"
        );
    }
}
