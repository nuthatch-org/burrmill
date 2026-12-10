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

/// Refused, not answered wrongly: DataFusion cannot execute the scalar subquery the rewrite makes
/// once it reads an outer column.
#[test]
fn a_correlated_row_subquery_is_refused() {
    let err = run("WITH o(id, a) AS (VALUES (1, 10), (2, 20)), \
                   i(oid, a, b) AS (VALUES (1, 10, 5), (2, 99, 5)) \
                   SELECT id FROM o WHERE (a, 5) IN (SELECT i.a, i.b FROM i WHERE i.oid = o.id)")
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
