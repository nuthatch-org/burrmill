//! Answers from DuckDB's `test/sql/function` that Burrmill gave wrong (#420), each as DuckDB gives it.

use burrmill::Engine;
use serde_json::{Value, json};

fn rows(e: &Engine, sql: &str) -> Vec<Value> {
    e.sql(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .collect()
}

/// ORDER BY an INTERVAL orders as DuckDB compares: a month is 30 days, so 1 month sorts before 31
/// days and -31 days before -1 month (test/sql/function/list/list_sort_interval.test:10, :76).
/// Arrow sorts the months, days and nanoseconds fields one by one.
#[test]
fn order_by_interval_normalizes() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT i FROM (VALUES (INTERVAL '31 days'), (INTERVAL '1 month')) t(i) \
         ORDER BY i",
    );
    assert_eq!(
        got,
        vec![
            json!({"i": "Interval { months: 1, days: 0, nanos: 0 }"}),
            json!({"i": "Interval { months: 0, days: 31, nanos: 0 }"})
        ]
    );
    let got = rows(
        &e,
        "SELECT i FROM (VALUES (INTERVAL '-1 month'), (INTERVAL '-31 days')) t(i) \
         ORDER BY i",
    );
    assert_eq!(
        got,
        vec![
            json!({"i": "Interval { months: 0, days: -31, nanos: 0 }"}),
            json!({"i": "Interval { months: -1, days: 0, nanos: 0 }"})
        ]
    );
}

/// `length` of a list is its element count, and `cardinality` of a list its outer count
/// (test/sql/function/list/array_length.test:5, :10, cardinality_list.test:25). `length` counted the
/// characters of the list's text (9 for `[1, 2, 3]`) and `cardinality` every element at every depth.
#[test]
fn length_and_cardinality_count_the_outer_list() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT length([1,2,3]) AS a, length([]) AS b, length('héllo') AS c, \
         cardinality([[1, 2], [3]]) AS d, cardinality([]) AS e, cardinality(['a', NULL, 'c']) AS f, \
         cardinality(NULL::INTEGER[]) AS g, cardinality(MAP {'a': 1, 'b': 2}) AS h",
    );
    assert_eq!(
        got,
        vec![json!({"a": 3, "b": 0, "c": 5, "d": 2, "e": 0, "f": 3, "g": null, "h": 2})]
    );
}

/// `list_has_any` and `list_has_all` of a NULL list are NULL, a NULL element still matches nothing
/// (test/sql/function/list/list_has_any_and_has_all.test:44, :56).
#[test]
fn has_any_and_has_all_of_a_null_list_are_null() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT list_has_any(NULL::INT[], [1]) AS a, list_has_any([1], NULL::INT[]) AS b, \
         list_has_all(NULL::INT[], NULL::INT[]) AS c, list_has_all([1, 2, 3], [2, 3, NULL]) AS g, cardinality(NULL) AS h, list_has_any([1, NULL], [NULL, 3]) AS d, \
         list_has_any([1, 2], [2, 3]) AS e, list_has_all([1, 2], [2, 3]) AS f",
    );
    assert_eq!(
        got,
        vec![
            json!({"a": null, "b": null, "c": null, "d": false, "e": true, "f": false, "g": true, "h": null})
        ]
    );
}

/// `list_intersect` leaves out NULLs and is empty for a NULL right side, `flatten` leaves out NULL
/// lists (test/sql/function/list/list_intersect.test:30, :51, :72, flatten.test:48).
#[test]
fn intersect_and_flatten_drop_nulls() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT CAST(list_intersect([NULL, 'a', 'b', 'c'], [NULL, 'b', 'c', 'd']) AS VARCHAR) AS a, \
         CAST(list_intersect([1, 2, 3], NULL::INT[]) AS VARCHAR) AS b, \
         CAST(list_intersect(NULL::INT[], [1]) AS VARCHAR) AS c, \
         CAST(list_intersect([[1, 2, 3], NULL, [3, 2, 1]], [[2, 3, 4], NULL, [1, 2, 3]]) AS VARCHAR) AS d, \
         CAST(flatten([NULL]) AS VARCHAR) AS e, CAST(flatten([[1], NULL, [2]]) AS VARCHAR) AS f, \
         CAST(flatten(NULL) AS VARCHAR) AS g",
    );
    assert_eq!(
        got,
        vec![json!({
            "a": "[b, c]", "b": "[]", "c": null, "d": "[[1, 2, 3]]",
            "e": "[]", "f": "[1, 2]", "g": null
        })]
    );
}

/// `epoch` of an INTERVAL counts a year as 365.25 days and a month as 30
/// (test/sql/function/interval/test_extract.test:95, test_date_part.test:53).
#[test]
fn epoch_of_an_interval() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT date_part('epoch', INTERVAL '2 years') AS a, EXTRACT(epoch FROM INTERVAL '16 months') AS b, \
         date_part('epoch', INTERVAL '42 days') AS c, date_part('epoch', INTERVAL '2066343400 microseconds') AS d",
    );
    assert_eq!(
        got,
        vec![json!({"a": 63115200.0, "b": 41925600.0, "c": 3628800.0, "d": 2066.3434})]
    );
}

/// `lpad` and `rpad` with an empty fill refuse when the string needs padding, as DuckDB does
/// (test/sql/function/string/test_pad.test:78, :98); one that needs none answers (:19, :24).
#[test]
fn pad_with_an_empty_fill_refuses_only_when_it_must_pad() {
    let e = Engine::open_empty().unwrap();
    for sql in [
        "SELECT lpad('Hello', 10, '') AS a",
        "SELECT rpad('Hello', 10, '') AS a",
        "SELECT lpad(x, 10, '') AS a FROM (VALUES ('Hello')) t(x)",
    ] {
        let err = e.sql(sql).expect_err(sql).to_string();
        assert!(err.contains("Insufficient padding"), "{sql}: {err}");
    }
    let got = rows(
        &e,
        "SELECT lpad('Base', 2, '') AS a, rpad('Base', 4, '') AS b, lpad(NULL, 5, '') AS c, \
         lpad('Base', NULL, '') AS d, lpad('Base', 7, '-') AS e",
    );
    assert_eq!(
        got,
        vec![json!({"a": "Ba", "b": "Base", "c": null, "d": null, "e": "---Base"})]
    );
}
