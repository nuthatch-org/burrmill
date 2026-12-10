//! Window frames and named windows as DuckDB reads them (#427).

use burrmill::Engine;
use serde_json::{Value, json};

fn rows(e: &Engine, sql: &str) -> Vec<Value> {
    e.sql(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .collect()
}

fn error(e: &Engine, sql: &str) -> String {
    e.sql(sql).expect_err(sql).to_string()
}

const T: &str = "(VALUES (1, 1), (2, 1), (3, 2), (4, 2)) AS t(x, y)";

/// `OVER (w ORDER BY x)` keeps `w`'s PARTITION BY (test/sql/window/test_window_clause.test:25).
#[test]
fn a_window_starts_from_a_named_one() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        &format!(
            "SELECT count(*) OVER (w ORDER BY x) AS c FROM {T} WINDOW w AS (PARTITION BY y) ORDER BY x"
        ),
    );
    assert_eq!(
        got,
        vec![
            json!({"c": 1}),
            json!({"c": 2}),
            json!({"c": 1}),
            json!({"c": 2})
        ]
    );
}

#[test]
fn overriding_a_named_window_is_refused_in_duckdbs_words() {
    let e = Engine::open_empty().unwrap();
    let over = |w: &str, o: &str| {
        error(
            &e,
            &format!("SELECT count(*) OVER ({o}) FROM {T} WINDOW w AS ({w})"),
        )
    };
    assert!(
        over("ORDER BY x DESC", "w ORDER BY x")
            .contains("Cannot override ORDER BY clause of window \"w\"")
    );
    assert!(
        over("PARTITION BY x", "w PARTITION BY y")
            .contains("Cannot override PARTITION BY clause of window \"w\"")
    );
    assert!(over("ORDER BY x ROWS 1 PRECEDING", "w").contains("frame clause"));
    assert!(
        error(
            &e,
            &format!("SELECT sum(x) OVER c FROM {T} WINDOW c AS (), C AS (ORDER BY x)")
        )
        .contains("already defined")
    );
}

/// `EXCLUDE NO OTHERS` is the frame as written; the other exclusions are refused by name.
#[test]
fn exclude_no_others_reads_and_the_rest_are_refused() {
    let e = Engine::open_empty().unwrap();
    let frame = "ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW";
    let plain = rows(
        &e,
        &format!("SELECT sum(x) OVER ({frame}) AS s FROM {T} ORDER BY x"),
    );
    let no_others = rows(
        &e,
        &format!("SELECT sum(x) OVER ({frame} EXCLUDE NO OTHERS) AS s FROM {T} ORDER BY x"),
    );
    assert_eq!(plain, no_others);
    for kind in ["CURRENT ROW", "GROUP", "TIES"] {
        let why = error(
            &e,
            &format!("SELECT sum(x) OVER ({frame} EXCLUDE {kind}) FROM {T}"),
        );
        assert!(
            why.contains("EXCLUDE on a window frame is not supported here"),
            "{why}"
        );
    }
    let why = error(
        &e,
        &format!("SELECT lead(x) OVER ({frame} EXCLUDE TIES) FROM {T}"),
    );
    assert!(
        why.contains("EXCLUDE is not supported for the window function"),
        "{why}"
    );
}

/// Window edge cases where DataFusion answered something else (#427).
#[test]
fn window_edge_cases_answer_as_duckdb_does() {
    let e = Engine::open_empty().unwrap();
    let col = |sql: &str| -> Vec<Value> {
        rows(&e, sql)
            .into_iter()
            .map(|r| r.as_object().unwrap().values().next().unwrap().clone())
            .collect()
    };
    let nulls = |n: usize| vec![Value::Null; n];
    let vals = "(VALUES (1, 10), (2, NULL), (3, 30)) AS t(id, v)";
    // bit_xor over a frame with no row is NULL, not 0.
    assert_eq!(
        col(&format!(
            "SELECT bit_xor(id) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) \
             FROM {vals} ORDER BY id"
        )),
        vec![json!(2 ^ 3), json!(3), Value::Null]
    );
    // nth_value below 1 is NULL.
    assert_eq!(
        col(&format!(
            "SELECT nth_value(id, -1) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
             FROM {vals} ORDER BY id"
        )),
        nulls(3)
    );
    // lag and lead by 0 are the row's own value, NULL included, whatever the default.
    assert_eq!(
        col(&format!(
            "SELECT lag(v, 0, -1 IGNORE NULLS) OVER (ORDER BY id) FROM {vals} ORDER BY id"
        )),
        vec![json!(10), Value::Null, json!(30)]
    );
    // an offset that is NULL gives NULL.
    assert_eq!(
        col(&format!(
            "SELECT lead(v, try_cast('bad' AS BIGINT)) OVER (ORDER BY id) FROM {vals} ORDER BY id"
        )),
        nulls(3)
    );
}

/// `IGNORE NULLS` is for a window's value functions only.
#[test]
fn ignore_nulls_is_refused_where_duckdb_refuses_it() {
    let e = Engine::open_empty().unwrap();
    for m in ["IGNORE", "RESPECT"] {
        assert!(
            error(&e, &format!("SELECT abs(x {m} NULLS) FROM {T}"))
                .contains("RESPECT/IGNORE NULLS is not supported for non-window functions")
        );
        assert!(
            error(&e, &format!("SELECT sum(x {m} NULLS) FROM {T}"))
                .contains("RESPECT/IGNORE NULLS is not supported for non-window functions")
        );
        assert!(
            error(
                &e,
                &format!("SELECT sum(x {m} NULLS) OVER (ORDER BY x) FROM {T}")
            )
            .contains("RESPECT/IGNORE NULLS is not supported for windowed aggregates")
        );
    }
}

/// A named window belongs to the SELECT that defines it.
#[test]
fn a_named_window_is_scoped_to_its_select() {
    let e = Engine::open_empty().unwrap();
    assert_eq!(
        rows(
            &e,
            "SELECT sum(1) OVER w AS s, (SELECT 1) AS k WINDOW w AS (ORDER BY 1)"
        )
        .len(),
        1
    );
    assert!(
        error(&e, "SELECT (SELECT sum(1) OVER w) WINDOW w AS ()")
            .contains("window \"w\" does not exist")
    );
}
