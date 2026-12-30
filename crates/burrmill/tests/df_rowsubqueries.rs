//! `(a, b) IN (SELECT ...)`, `ROW(...)`, `NOT IN` and `op ANY/ALL` over a subquery of several columns.

use burrmill::Engine;
use serde_json::{Value, json};

fn run(sql: &str) -> Result<Vec<Value>, String> {
    let engine = Engine::open_empty().unwrap();
    let got = engine.sql(sql).map_err(|e| e.to_string())?;
    Ok(got
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .collect())
}

/// The one cell `SELECT <expr> AS x` gives.
fn x(expr: &str) -> Value {
    let rows = run(&format!("SELECT {expr} AS x")).unwrap_or_else(|e| panic!("{expr}\n{e}"));
    assert_eq!(rows.len(), 1, "{expr}");
    rows[0]["x"].clone()
}

const S: &str = "(SELECT * FROM (VALUES (1, 2), (3, 4)) AS t(a, b))";
const EMPTY: &str = "(SELECT * FROM (VALUES (1, 2)) AS t(a, b) WHERE false)";
const WITH_NULL: &str = "(SELECT * FROM (VALUES (1, 2), (CAST(NULL AS INT), 4)) AS t(a, b))";

#[test]
fn in_and_not_in_match_a_row_column_by_column() {
    assert_eq!(x(&format!("(1, 2) IN {S}")), json!(true));
    assert_eq!(x(&format!("(1, 4) IN {S}")), json!(false));
    assert_eq!(x(&format!("(1, 4) NOT IN {S}")), json!(true));
    assert_eq!(x(&format!("(1, 2) NOT IN {S}")), json!(false));
}

#[test]
fn an_empty_subquery_makes_any_false_and_all_true() {
    assert_eq!(x(&format!("(1, 2) IN {EMPTY}")), json!(false));
    assert_eq!(x(&format!("(1, 2) NOT IN {EMPTY}")), json!(true));
    assert_eq!(x(&format!("(1, 2) = ANY {EMPTY}")), json!(false));
    assert_eq!(x(&format!("(1, 2) < ANY {EMPTY}")), json!(false));
    assert_eq!(x(&format!("(1, 2) = ALL {EMPTY}")), json!(true));
    assert_eq!(x(&format!("(1, 2) <> ALL {EMPTY}")), json!(true));
    assert_eq!(x(&format!("(1, 2) > ALL {EMPTY}")), json!(true));
    // Not NULL, even when the left row is.
    assert_eq!(
        x(&format!("(CAST(NULL AS INT), 2) = ALL {EMPTY}")),
        json!(true)
    );
    assert_eq!(
        x(&format!("(CAST(NULL AS INT), 2) IN {EMPTY}")),
        json!(false)
    );
}

#[test]
fn null_decides_only_when_nothing_else_does() {
    // A match wins over a NULL comparison elsewhere.
    assert_eq!(x(&format!("(1, 2) IN {WITH_NULL}")), json!(true));
    assert_eq!(x(&format!("(1, 2) NOT IN {WITH_NULL}")), json!(false));
    // No match: (1,3) vs (NULL,4) is NULL AND false = false...
    assert_eq!(x(&format!("(1, 3) IN {WITH_NULL}")), json!(false));
    // ...while (1,4) vs (NULL,4) is NULL AND true = NULL.
    assert_eq!(x(&format!("(1, 4) IN {WITH_NULL}")), Value::Null);
    assert_eq!(x(&format!("(1, 4) NOT IN {WITH_NULL}")), Value::Null);
    // A NULL on the left.
    assert_eq!(x(&format!("(CAST(NULL AS INT), 2) IN {S}")), Value::Null);
    assert_eq!(x(&format!("(CAST(NULL AS INT), 9) IN {S}")), json!(false));
    assert_eq!(
        x(&format!("(CAST(NULL AS INT), 9) NOT IN {S}")),
        json!(true)
    );
    // ALL: one false decides, else NULL if any is.
    let unknown = "(SELECT * FROM (VALUES (1, 2), (CAST(NULL AS INT), 2)) AS t(a, b))";
    assert_eq!(x(&format!("(1, 2) = ALL {unknown}")), Value::Null);
    assert_eq!(x(&format!("(1, 2) = ALL {WITH_NULL}")), json!(false));
    assert_eq!(x(&format!("(1, 3) = ALL {unknown}")), json!(false));
}

#[test]
fn row_is_the_same_as_a_parenthesised_list() {
    for (l, want) in [("(1, 2)", true), ("(1, 4)", false)] {
        let r = l.replace('(', "ROW(");
        assert_eq!(x(&format!("{l} IN {S}")), json!(want));
        assert_eq!(x(&format!("{r} IN {S}")), json!(want), "{r}");
        assert_eq!(x(&format!("{r} NOT IN {S}")), json!(!want), "{r}");
        assert_eq!(x(&format!("{r} = ANY {S}")), json!(want), "{r}");
        assert_eq!(x(&format!("row(1, 2) = ANY {S}")), json!(true));
    }
}

#[test]
fn ordering_is_lexicographic() {
    let one = "(SELECT * FROM (VALUES (1, 3)) AS t(a, b))";
    let two = "(SELECT * FROM (VALUES (1, 2)) AS t(a, b))";
    assert_eq!(x(&format!("(1, 2) < ANY {one}")), json!(true));
    assert_eq!(x(&format!("(1, 3) > ANY {two}")), json!(true));
    assert_eq!(x(&format!("(1, 3) < ANY {two}")), json!(false));
    assert_eq!(x(&format!("(1, 2) > ANY {one}")), json!(false));
    // Equal rows: strict is false, inclusive true.
    assert_eq!(x(&format!("(1, 3) < ANY {one}")), json!(false));
    assert_eq!(x(&format!("(1, 3) <= ANY {one}")), json!(true));
    assert_eq!(x(&format!("(1, 3) >= ANY {one}")), json!(true));
    assert_eq!(x(&format!("(1, 3) > ANY {one}")), json!(false));
    // The first column decides when it differs, whatever the second says.
    let lo = "(SELECT * FROM (VALUES (2, 0)) AS t(a, b))";
    assert_eq!(x(&format!("(1, 9) < ANY {lo}")), json!(true));
    assert_eq!(x(&format!("(3, 0) > ANY {lo}")), json!(true));
    assert_eq!(x(&format!("(1, 9) > ANY {lo}")), json!(false));
    // ALL over several rows.
    let rows = "(SELECT * FROM (VALUES (1, 3), (2, 0)) AS t(a, b))";
    assert_eq!(x(&format!("(1, 2) < ALL {rows}")), json!(true));
    assert_eq!(x(&format!("(1, 3) < ALL {rows}")), json!(false));
    assert_eq!(x(&format!("(1, 3) <= ALL {rows}")), json!(true));
}

/// In a WHERE, a subquery that reads an outer column answers when it selects plain columns (#568):
/// the comparison goes into its own WHERE. DuckDB itself refuses this ("Correlated IN/ANY/ALL with
/// multiple columns not yet supported"), so the answers are the three-valued ones worked by hand.
#[test]
fn a_correlated_row_subquery_in_a_where_answers() {
    let with = "WITH o(id, a) AS (VALUES (1, 10), (2, 20), (3, NULL)), \
                i(oid, a, b) AS (VALUES (1, 10, 5), (2, 99, 5), (3, 1, 5))";
    for (cond, want) in [
        (
            "(o.a, 5) IN (SELECT i.a, i.b FROM i WHERE i.oid = o.id)",
            vec![1],
        ),
        (
            "(o.a, 5) NOT IN (SELECT i.a, i.b FROM i WHERE i.oid = o.id)",
            vec![2],
        ),
        (
            "(o.a, 5) = ANY (SELECT i.a, i.b FROM i WHERE i.oid = o.id)",
            vec![1],
        ),
        (
            "(o.a, 5) <> ALL (SELECT i.a, i.b FROM i WHERE i.oid = o.id)",
            vec![2],
        ),
    ] {
        let sql = format!("{with} SELECT id FROM o WHERE {cond} ORDER BY id");
        let got: Vec<i64> = run(&sql)
            .unwrap_or_else(|e| panic!("{sql}\n{e}"))
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect();
        assert_eq!(got, want, "{cond}");
    }
}

/// Still refused, not answered wrongly: outside a WHERE condition of its own, or over a subquery
/// that is more than columns, a correlated row subquery is a scalar subquery DataFusion cannot run.
#[test]
fn a_correlated_row_subquery_elsewhere_is_refused() {
    let err = run("WITH o(id, a) AS (VALUES (1, 10), (2, 20)), \
                   i(oid, a, b) AS (VALUES (1, 10, 5), (2, 99, 5)) \
                   SELECT (a, 5) IN (SELECT i.a, i.b FROM i WHERE i.oid = o.id) AS x FROM o")
    .unwrap_err();
    assert!(
        err.contains("Physical plan does not support logical expression ScalarSubquery"),
        "{err}"
    );
}

#[test]
fn a_wildcard_subquery_of_the_right_width_answers() {
    assert_eq!(
        run("SELECT (1, 2) IN (SELECT * FROM (VALUES (1, 2)) AS t(a, b)) AS x").unwrap(),
        vec![json!({"x": true})]
    );
}

/// The wildcard's width is not counted, so a wrong one surfaces as the alias-count error of the
/// rewrite's own `AS __bm_row(...)`, not as DuckDB's column-count message. An error either way.
#[test]
fn a_wildcard_subquery_of_the_wrong_width_is_an_alias_count_error() {
    for (cols, n) in [("(1, 2, 3)", 3), ("(1)", 1)] {
        let err = run(&format!(
            "SELECT (1, 2) IN (SELECT * FROM (VALUES {cols}) AS t) AS x"
        ));
        let err = err.unwrap_err();
        assert!(
            err.contains(&format!(
                "Source table contains {n} columns but only 2 names given"
            )),
            "{err}"
        );
    }
}

/// A row of columns on the left, in a WHERE, over tables with NULLs on either side (#568): each
/// answer is DuckDB v2.0.1's on the same tables.
const TABLES: &str = "WITH l(id, a, b) AS (VALUES (1, 1, 2), (2, 1, 9), (3, NULL, 2), (4, 1, NULL), \
                      (5, NULL, NULL), (6, 7, 7), (7, 9, 9)), \
                      r(x, y) AS (VALUES (1, 2), (3, NULL), (NULL, 4), (7, 8))";
const NO_NULLS: &str = "WITH l(id, a, b) AS (VALUES (1, 1, 2), (2, 1, 9), (3, NULL, 2), (4, 1, NULL)), \
                        r(x, y) AS (VALUES (1, 2), (3, 4))";

fn ids(with: &str, cond: &str) -> Vec<i64> {
    let sql = format!("{with} SELECT id FROM l WHERE {cond} ORDER BY id");
    run(&sql)
        .unwrap_or_else(|e| panic!("{sql}\n{e}"))
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect()
}

#[test]
fn a_row_of_columns_in_a_where_is_a_semi_join() {
    let s = "(SELECT x, y FROM r)";
    assert_eq!(ids(TABLES, &format!("(a, b) IN {s}")), vec![1]);
    assert_eq!(ids(TABLES, &format!("(a, b) = ANY {s}")), vec![1]);
    assert_eq!(ids(TABLES, &format!("ROW(a, b) IN {s}")), vec![1]);
}

#[test]
fn a_row_of_columns_not_in_a_where_keeps_only_what_is_certainly_absent() {
    let s = "(SELECT x, y FROM r)";
    // Rows 3, 4 and 5 compare NULL with some row of r, (1, 2) or (3, NULL) or (NULL, 4), and are
    // never false against all of them; 2, 6 and 7 are false against every row.
    assert_eq!(ids(TABLES, &format!("(a, b) NOT IN {s}")), vec![2, 6, 7]);
    assert_eq!(ids(TABLES, &format!("(a, b) <> ALL {s}")), vec![2, 6, 7]);
    // With no NULL in r, a NULL on the left still compares NULL with a row that matches on the
    // other column, and false, which is not enough, with the rest: row 3 stays out.
    let t = "(SELECT x, y FROM r)";
    assert_eq!(ids(NO_NULLS, &format!("(a, b) NOT IN {t}")), vec![2]);
    assert_eq!(ids(NO_NULLS, &format!("(a, b) IN {t}")), vec![1]);
}

#[test]
fn an_ordered_comparison_of_a_row_of_columns_over_a_subquery() {
    // DuckDB orders a NULL last in a row comparison, so the left rows here have none.
    let s = "(SELECT x, y FROM r WHERE x IS NOT NULL AND y IS NOT NULL)";
    let full = "a IS NOT NULL AND b IS NOT NULL AND";
    assert_eq!(
        ids(TABLES, &format!("{full} (a, b) < ANY {s}")),
        vec![1, 2, 6]
    );
    assert_eq!(ids(TABLES, &format!("{full} (a, b) >= ALL {s}")), vec![7]);
}

#[test]
fn a_row_subquery_over_a_column_row_combines_with_other_conditions() {
    let s = "(SELECT x, y FROM r)";
    assert_eq!(ids(TABLES, &format!("id > 0 AND ((a, b) IN {s})")), vec![1]);
    assert_eq!(
        ids(TABLES, &format!("id > 1 AND (a, b) IN {s}")),
        Vec::<i64>::new()
    );
}

/// A bare outer name in a correlated subquery is not moved into the subquery, where it would bind
/// to the subquery's own column of that name: it stays refused.
#[test]
fn a_bare_outer_name_in_a_correlated_row_subquery_is_not_answered_wrongly() {
    let r = run("WITH o(id, a) AS (VALUES (1, 10), (2, 20)), \
                 i(oid, a, b) AS (VALUES (1, 10, 5), (2, 99, 5)) \
                 SELECT id FROM o WHERE (a, 5) IN (SELECT i.a, i.b FROM i WHERE i.oid = o.id)");
    assert!(r.is_err(), "{r:?}");
}

#[test]
fn correlated_not_in_with_one_tuple_column_matches_null_fields() {
    let rows = run(
        "SELECT a FROM (VALUES (1,NULL,1),(2,3,2),(3,NULL,3),(4,NULL,NULL)) t(a,b,c)
         WHERE (a,b) NOT IN (
             SELECT (x,y) FROM (VALUES (1,NULL,1),(2,NULL,2)) r(x,y,k) WHERE k=c
         ) ORDER BY a",
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![json!({"a": 2}), json!({"a": 3}), json!({"a": 4})]
    );
}

#[test]
fn correlated_not_in_ranks_before_testing_membership() {
    let sql = include_str!("../../../corpus/regressions/correlated-ranked-not-in.sql");
    let projected = run(sql).unwrap();
    assert_eq!(
        projected,
        vec![
            json!({"id": 1, "absent": true}),
            json!({"id": 2, "absent": true}),
            json!({"id": 3, "absent": null}),
            json!({"id": 4, "absent": null}),
            json!({"id": 5, "absent": false}),
            json!({"id": 6, "absent": true}),
            json!({"id": 6, "absent": true}),
            json!({"id": 7, "absent": null}),
        ]
    );
    let filtered = sql
        .replace(
            "SELECT o.id, o.x NOT IN",
            "SELECT o.id FROM o WHERE o.x NOT IN",
        )
        .replace(") AS absent\nFROM o ORDER BY id;", ") ORDER BY id;");
    assert_eq!(
        run(&filtered).unwrap(),
        vec![
            json!({"id": 1}),
            json!({"id": 2}),
            json!({"id": 6}),
            json!({"id": 6})
        ]
    );
}
