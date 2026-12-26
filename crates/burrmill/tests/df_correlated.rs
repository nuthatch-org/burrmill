//! Correlated subqueries whose decorrelation lost a LIMIT, OFFSET or aggregate row.

use burrmill::Engine;
use serde_json::{Value, json};

fn rows(sql: &str) -> Vec<Value> {
    let engine = Engine::open_empty().unwrap();
    let got = engine.sql(sql).unwrap_or_else(|e| panic!("{sql}\n{e}"));
    got.iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .collect()
}

/// `EXISTS (SELECT 1 FROM s i WHERE i.v = o.v OFFSET 1)` is true when the correlated subquery has
/// more than one row, not whenever it has one; DuckDB 2.0.1.
#[test]
fn a_correlated_exists_keeps_its_offset() {
    let with = "WITH o(v) AS (VALUES (1), (2), (3), (NULL)), \
                s(v) AS (VALUES (1), (1), (2), (NULL))";
    assert_eq!(
        rows(&format!(
            "{with} SELECT v FROM o WHERE EXISTS \
             (SELECT 1 FROM s i WHERE i.v = o.v OFFSET 1) ORDER BY v NULLS LAST"
        )),
        vec![json!({"v": 1})]
    );
    assert_eq!(
        rows(&format!(
            "{with} SELECT v FROM o WHERE NOT EXISTS \
             (SELECT 1 FROM s i WHERE i.v = o.v OFFSET 1) ORDER BY v NULLS LAST"
        )),
        vec![json!({"v": 2}), json!({"v": 3}), json!({"v": null})]
    );
    assert_eq!(
        rows(&format!(
            "{with} SELECT v FROM o WHERE EXISTS \
             (SELECT 1 FROM s i WHERE i.v = o.v OFFSET 1 LIMIT 1) ORDER BY v NULLS LAST"
        )),
        vec![json!({"v": 1})]
    );
    assert_eq!(
        rows(&format!(
            "{with} SELECT v FROM o WHERE EXISTS \
             (SELECT 1 FROM s i WHERE i.v = o.v OFFSET 2) ORDER BY v NULLS LAST"
        )),
        Vec::<Value>::new()
    );
}

/// An ungrouped aggregate returns one row even over no input, so `EXISTS` over it is always true
/// and `NOT EXISTS` always false, including for an outer NULL key; DuckDB 2.0.1.
#[test]
fn an_exists_over_an_ungrouped_aggregate_is_always_true() {
    let with = "WITH a(g) AS (VALUES (1), (2), (NULL)), \
                n(g, x) AS (VALUES (1, 10), (2, 20))";
    let all = vec![json!({"g": 1}), json!({"g": 2}), json!({"g": null})];
    for agg in ["sum(b.x)", "count(*)"] {
        assert_eq!(
            rows(&format!(
                "{with} SELECT g FROM a WHERE EXISTS \
                 (SELECT {agg} FROM n b WHERE b.g = a.g) ORDER BY g NULLS LAST"
            )),
            all
        );
        assert_eq!(
            rows(&format!(
                "{with} SELECT g FROM a WHERE NOT EXISTS \
                 (SELECT {agg} FROM n b WHERE b.g = a.g) ORDER BY g NULLS LAST"
            )),
            Vec::<Value>::new()
        );
    }
    let empty = "WITH a(g) AS (VALUES (1), (NULL)), \
                 n(g, x) AS (SELECT 1, 1 WHERE false)";
    assert_eq!(
        rows(&format!(
            "{empty} SELECT g FROM a WHERE EXISTS \
             (SELECT sum(b.x) FROM n b WHERE b.g = a.g) ORDER BY g NULLS LAST"
        )),
        vec![json!({"g": 1}), json!({"g": null})]
    );
    // HAVING keeps the one row only where its condition holds.
    assert_eq!(
        rows(&format!(
            "{with} SELECT g FROM a WHERE EXISTS (SELECT sum(b.x) FROM n b \
             WHERE b.g = a.g HAVING count(*) = 0) ORDER BY g NULLS LAST"
        )),
        vec![json!({"g": null})]
    );
    assert_eq!(
        rows(&format!(
            "{with} SELECT g FROM a WHERE NOT EXISTS (SELECT sum(b.x) FROM n b \
             WHERE b.g = a.g HAVING count(*) = 0) ORDER BY g NULLS LAST"
        )),
        vec![json!({"g": 1}), json!({"g": 2})]
    );
    assert_eq!(
        rows(&format!(
            "{with} SELECT g FROM a WHERE EXISTS (SELECT sum(b.x) FROM n b \
             WHERE b.g = a.g HAVING sum(b.x) > 15) ORDER BY g NULLS LAST"
        )),
        vec![json!({"g": 2})]
    );
}

/// A correlated `NOT IN` over an empty subquery is true; the NULL-aware anti join saw the NULL
/// key from the correlation and dropped every outer row; DuckDB 2.0.1.
#[test]
fn a_correlated_not_in_ignores_the_correlated_keys_null() {
    assert_eq!(
        rows(
            "WITH t(k, v) AS (VALUES (1, 5), (2, 6), (NULL, 7)) \
             SELECT k, v FROM t WHERE k NOT IN \
             (SELECT c.k FROM t AS c WHERE c.k = t.k AND c.v > t.v) ORDER BY k NULLS LAST"
        ),
        vec![
            json!({"k": 1, "v": 5}),
            json!({"k": 2, "v": 6}),
            json!({"k": null, "v": 7}),
        ]
    );
    assert_eq!(
        rows(
            "WITH t(k, v) AS (VALUES (1, 5), (1, 6), (2, 7), (NULL, 8)) \
             SELECT k, v FROM t WHERE k NOT IN \
             (SELECT c.k FROM t AS c WHERE c.k = t.k AND c.v > t.v) \
             ORDER BY k NULLS LAST, v"
        ),
        vec![
            json!({"k": 1, "v": 6}),
            json!({"k": 2, "v": 7}),
            json!({"k": null, "v": 8}),
        ]
    );
    // A NULL selected by the correlated subquery still makes a non-NULL probe unknown.
    assert_eq!(
        rows(
            "WITH t(k, v) AS (VALUES (1, 5), (1, NULL), (2, 6), (NULL, 7)) \
             SELECT k, v FROM t WHERE v NOT IN (SELECT c.v FROM t AS c WHERE c.k = t.k) \
             ORDER BY k NULLS LAST, v NULLS LAST"
        ),
        vec![json!({"k": null, "v": 7})]
    );
}
