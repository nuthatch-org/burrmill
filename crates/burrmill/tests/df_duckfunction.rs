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

fn fails(e: &Engine, sql: &str) -> String {
    match e.sql(sql) {
        Ok(_) => panic!("{sql} should fail"),
        Err(err) => err.to_string(),
    }
}

/// `round` of a DOUBLE reads the stored value: a precision past 22 keeps it, one below -308 gives
/// 0, and 2.675 rounds down as its digits sit below the midpoint (test_round.test:26, :36,
/// test_round_double_exact_midpoint.test:44). DataFusion's `x * 10^n / 10^n` was NaN there.
#[test]
fn round_of_a_double_is_exact() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT round(42.1235::DOUBLE, 1000) AS a, round(42::DOUBLE, -1000) AS b, \
         round(2.675::DOUBLE, 2) AS c, round(0.125::DOUBLE, 2) AS d, round(-2.5::DOUBLE, 0) AS e, \
         round(1.5e-22::DOUBLE, 22) AS f, round(1234.5::DOUBLE, -2) AS g",
    );
    assert_eq!(
        got,
        vec![
            json!({"a": 42.1235, "b": 0.0, "c": 2.67, "d": 0.13, "e": -3.0, "f": 1e-22, "g": 1200.0})
        ]
    );
}

/// A negative FOR is none (overlay.test:77, :82); SIMILAR TO matches the whole text
/// (test_similar_to.test:81); an empty delimiter splits between characters
/// (test_split_part.test:60).
#[test]
fn overlay_similar_to_and_split_part_follow_duckdb() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT overlay('33333rce' placing 'resou' from 1 for -1) AS a, \
         'aaa' SIMILAR TO '^a' AS b, 'aaa' SIMILAR TO 'a+' AS c, 'aaa' NOT SIMILAR TO 'a' AS d, \
         split_part('a,b,c', '', 3) AS e, split_part('', '', 1) AS f",
    );
    assert_eq!(
        got,
        vec![json!({"a": "resource", "b": false, "c": true, "d": true, "e": "b", "f": ""})]
    );
}

/// What DuckDB refuses and Burrmill answered: chained comparisons, an `array_length` dimension out
/// of range, a NULL element in `array_distance`, `-128::TINYINT // -1`, `%c` of a byte past ASCII,
/// `flatten` of a list of scalars and `concat_ws` of nested lists.
#[test]
fn refusals_duckdb_makes() {
    let e = Engine::open_empty().unwrap();
    assert!(fails(&e, "SELECT 1 < 2 < 3").contains("Chained comparisons are not supported"));
    assert!(fails(&e, "SELECT array_length(ARRAY[1, 2, 3], 2)").contains("out of range"));
    assert!(fails(&e, "SELECT array_length(ARRAY[1, 2, 3], 0)").contains("out of range"));
    assert!(
        fails(
            &e,
            "SELECT array_distance([1, NULL, 3]::FLOAT[3], [1, 2, 3]::FLOAT[3])"
        )
        .contains("left argument can not contain NULL values")
    );
    fails(&e, "SELECT (-128)::TINYINT // (-1)::TINYINT");
    assert!(fails(&e, "SELECT printf('%c', 255)").contains("Invalid UTF8"));
    fails(&e, "SELECT flatten(['a', 'b', 'c']::VARCHAR[3])");
    fails(&e, "SELECT concat_ws(',', [['a', 'b'], ['c']])");
    let got = rows(
        &e,
        "SELECT array_length(ARRAY[1, 2, 3], 1) AS a, (-127)::TINYINT // (-1)::TINYINT AS b, \
         printf('%c', 65) AS c",
    );
    assert_eq!(got, vec![json!({"a": 3, "b": 127, "c": "A"})]);
}

/// The last of test/sql/function's wrong answers: `reverse` keeps a grapheme cluster whole
/// (test_complex_unicode.test:49-64), `round` of an integer past its type is an error
/// (test_round_integers.test:101), `printf` groups with `'`, `_` and `.` (test_format_extensions.test:22),
/// `{:.3}` of 0.0 is `0.00` (test_format.test:95), `TRIM` of three arguments and `<=>` are refused.
#[test]
fn grapheme_reverse_integer_round_and_separators() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT reverse('S\u{0308}a') AS a, reverse('\u{1F926}\u{1F3FC}\u{200D}\u{2642}\u{FE0F}') AS b, \
         round(4000000000000000000::BIGINT, -19) AS c, round(124::TINYINT, -1) AS d, \
         printf('%.d', 123456789) AS e, printf('%_d', 123456789) AS f, printf('%''d', 123456789) AS g, \
         printf('%.0d', 123456789) AS h, format('{:.3}', 0.0) AS i",
    );
    assert_eq!(
        got,
        vec![json!({
            "a": "aS\u{0308}",
            "b": "\u{1F926}\u{1F3FC}\u{200D}\u{2642}\u{FE0F}",
            "c": 0, "d": 120,
            "e": "123.456.789", "f": "123_456_789", "g": "123'456'789", "h": "123456789",
            "i": "0.00"
        })]
    );
    fails(&e, "SELECT round(9223372036854775807::BIGINT, -19)");
    fails(&e, "SELECT round(127::TINYINT, -1)");
    fails(&e, "SELECT TRIM('hello', 'world', 'aaa')");
    fails(&e, "SELECT [1.0, 2.0] <=> [2.0, 4.0]");
}

#[test]
fn list_concat_skips_null_lists_but_pipes_propagate_them() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT list_concat(NULL, [1, 2]) = [1, 2] AS a, list_concat([1], NULL, [2]) = [1, 2] AS b,
        ([1] || NULL::INT[]) IS NULL AS c, typeof([1] || NULL::INT[]) AS d,
        typeof(NULL::INT[3] || [2]) AS e, typeof([1] || NULL::BIGINT[]) AS f",
    );
    assert_eq!(
        got,
        vec![json!({"a":true,"b":true,"c":true,"d":"INTEGER[]","e":"INTEGER[]","f":"BIGINT[]"})]
    );
}

/// `COALESCE` reaches every argument up to the first that is not a NULL constant, so a division by
/// zero there raises (test/sql/function/generic/constant_argument_errors.test:24). One behind an
/// argument that may hold a value stays NULL.
#[test]
fn coalesce_raises_from_an_argument_it_must_reach() {
    let e = Engine::open_empty().unwrap();
    for t in ["TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT"] {
        fails(
            &e,
            &format!("SELECT COALESCE(NULL::{t}, -(1::{t} // 0::{t})) AS a"),
        );
    }
    fails(&e, "SELECT ifnull(NULL, 1 // 0) AS a");
    fails(&e, "SELECT coalesce(1 // 0, 2) AS a");
    fails(
        &e,
        "SELECT coalesce(a // b, 5) AS a FROM (VALUES (1, 0)) t(a, b)",
    );
    let got = rows(
        &e,
        "SELECT coalesce(a, 1 // 0) AS a, coalesce(NULL, 7, 1 // 0) AS b FROM (VALUES (1), (2)) t(a) \
         ORDER BY a",
    );
    assert_eq!(got, vec![json!({"a": 1, "b": 7}), json!({"a": 2, "b": 7})]);
}

/// `min` and `max` of structs put a NULL field after every value
/// (test/sql/function/list/aggregates/minmax_nested.test:36,
/// test/sql/types/nested/struct/struct_aggregates.test:34).
#[test]
fn min_and_max_of_structs_order_a_null_field_last() {
    let e = Engine::open_empty().unwrap();
    let t = "(VALUES ({'i': 1}), ({'i': NULL}), (NULL)) t(s)";
    let got = rows(
        &e,
        &format!("SELECT min(s).i AS a, max(s).i AS b, max(s) IS NULL AS c FROM {t}"),
    );
    assert_eq!(got, vec![json!({"a": 1, "b": null, "c": false})]);
    let got = rows(
        &e,
        &format!("SELECT DISTINCT m.i AS a FROM (SELECT max(s) OVER () AS m FROM {t}) w"),
    );
    assert_eq!(got, vec![json!({"a": null})]);
    // A frame that rows leave.
    let got = rows(
        &e,
        "SELECT m.i AS a, m IS NULL AS n FROM (SELECT x, max(s) OVER (ORDER BY x \
         ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS m FROM (VALUES (1, {'i': 3}), (2, {'i': 1}), \
         (3, {'i': 2}), (4, {'i': NULL}), (5, {'i': 0}), (6, NULL), (7, NULL)) t(x, s)) w ORDER BY x",
    );
    let row = |a: Option<i64>, n: bool| json!({"a": a, "n": n});
    assert_eq!(
        got,
        vec![
            row(Some(3), false),
            row(Some(3), false),
            row(Some(2), false),
            row(None, false),
            row(None, false),
            row(Some(0), false),
            row(None, true)
        ]
    );
    // Over several batches, and grouped.
    let got = rows(
        &e,
        "SELECT g, m.a AS a, m.b AS b FROM (SELECT v % 2 AS g, \
         max({'a': v % 3, 'b': nullif(v, 7)}) AS m FROM range(20000) r(v) GROUP BY g) x ORDER BY g",
    );
    assert_eq!(
        got,
        vec![
            json!({"g": 0, "a": 2, "b": 19994}),
            json!({"g": 1, "a": 2, "b": 19997})
        ]
    );
}

/// A step whose parts differ in sign is refused unless a bound is NULL
/// (test/sql/function/list/generate_series_timestamp.test:63).
#[test]
fn a_series_step_of_mixed_signs_raises() {
    let e = Engine::open_empty().unwrap();
    let step = "INTERVAL '3' MONTH - INTERVAL '3' DAY";
    for f in ["generate_series", "range"] {
        for kind in ["TIMESTAMP", "DATE"] {
            let sql = format!("SELECT {f}({kind} '2020-01-01', {kind} '2020-06-01', {step}) AS a");
            let err = e.sql(&sql).expect_err(&sql).to_string();
            assert!(err.contains("mix of negative/positive"), "{sql}: {err}");
        }
    }
    let got = rows(
        &e,
        &format!("SELECT generate_series(TIMESTAMP '2020-01-01', NULL, {step}) IS NULL AS a"),
    );
    assert_eq!(got, vec![json!({"a": true})]);
}

/// `unnest` inside a lambda is refused, as DuckDB refuses it
/// (test/sql/function/list/lambdas/incorrect.test:225); it answered a row per element.
#[test]
fn unnest_inside_a_lambda_is_refused() {
    let e = Engine::open_empty().unwrap();
    let t = "FROM (VALUES ([[1, 2]], [3, 4])) t(i, other)";
    for sql in [
        format!("SELECT list_transform(i, x -> UNNEST(other)) {t}"),
        format!("SELECT list_transform(i, x -> UNNEST(x)) {t}"),
        format!("SELECT list_filter(other, x -> unnest([true])) {t}"),
        format!("SELECT [UNNEST(other) FOR y IN i] {t}"),
    ] {
        let err = e.sql(&sql).expect_err(&sql).to_string();
        assert!(err.contains("UNNEST in lambda"), "{sql}: {err}");
    }
    let got = rows(&e, "SELECT unnest(list_transform([1], x -> x + 1)) AS a");
    assert_eq!(got, vec![json!({"a": 2})]);
}

/// A DECIMAL becomes the nearest DOUBLE, so a literal just below a half stays below it
/// (test/sql/function/numeric/test_round_double_exact_midpoint.test:38).
#[test]
fn a_long_decimal_literal_becomes_the_nearest_double() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT CAST(0.049999999999999996::DOUBLE AS VARCHAR) AS a, \
         CAST((0.049999999999999996::DOUBLE)::DECIMAL(3,1) AS VARCHAR) AS b",
    );
    assert_eq!(got, vec![json!({"a": "0.049999999999999996", "b": "0.0"})]);
}
