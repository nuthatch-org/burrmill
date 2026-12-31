//! Answers from DuckDB's `test/sql/types` that Burrmill gave wrong (#419), each as DuckDB gives it.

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
    match e.sql(sql) {
        Ok(_) => panic!("{sql}: answered where DuckDB raises an error"),
        Err(err) => err.to_string(),
    }
}

/// Text read as an INTERVAL the way DuckDB reads it, and an INTERVAL written as DuckDB writes it
/// (test/sql/types/interval/interval_constants.test:204, :252, :171, :391, test_interval.test:11,
/// interval_try_cast.test:70). Arrow read `'47.210'` as 3 years 11 months 6 days, kept the half of
/// `1.5 WEEK` as 84 hours, took `INTERVAL 3 decades` for 3 seconds named `decades`, and wrote
/// `24 mons`.
#[test]
fn intervals_parse_and_print_as_duckdb() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT '47.210'::INTERVAL::VARCHAR AS a, '-47.210'::INTERVAL::VARCHAR AS b, \
         '1.5 WEEK'::INTERVAL::VARCHAR AS c, '0.05 YEAR'::INTERVAL::VARCHAR AS d, \
         CAST(INTERVAL '1.5' HOUR AS VARCHAR) AS f, CAST(INTERVAL '-1.5' YEAR AS VARCHAR) AS g, \
         CAST(INTERVAL '1.5' SECOND AS VARCHAR) AS h, CAST(INTERVAL 3 decades AS VARCHAR) AS i, \
         CAST(INTERVAL 3 millennia AS VARCHAR) AS j, INTERVAL '2 years'::VARCHAR AS k, \
         INTERVAL '-2Y 4 days 5 Hours 1 MinUteS 3S 20mS 16uS'::VARCHAR AS l, \
         TRY_CAST('42 ' AS INTERVAL)::VARCHAR AS m, TRY_CAST('47.210 5' AS INTERVAL) AS n",
    );
    assert_eq!(
        got,
        vec![json!({
            "a": "00:00:47.21",
            "b": "-00:00:47.21",
            "c": "10 days 12:00:00",
            "d": "1 month",
            "f": "01:00:00",
            "g": "-1 year",
            "h": "00:00:01.5",
            "i": "30 years",
            "j": "3000 years",
            "k": "2 years",
            "l": "-2 years 4 days 05:01:03.020016",
            "m": "00:00:42",
            "n": null,
        })]
    );
    assert!(
        error(&e, "SELECT '47.210 5'::INTERVAL").contains("Could not convert string"),
        "a malformed interval is DuckDB's conversion error"
    );
}

/// Intervals compare normalized, a month as 30 days and a day as 24 hours, as in DuckDB; Arrow
/// compared the fields one by one (test/sql/types/interval/test_interval_comparison.test:11, :31,
/// :53, :114).
#[test]
fn intervals_compare_normalized() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT INTERVAL '30' DAY = INTERVAL '1' MONTH AS a, \
         INTERVAL '31' DAY > INTERVAL '1' MONTH AS b, \
         INTERVAL '30' HOUR <= INTERVAL '1' DAY AS c, \
         interval '1 month' - interval '4 days' = interval '26 days' AS d, \
         interval '1 day' - interval '1 hour' = interval '23 hours' AS f, \
         INTERVAL '40' DAY BETWEEN INTERVAL '1' MONTH AND INTERVAL '2' MONTH AS g",
    );
    assert_eq!(
        got,
        vec![json!({"a": true, "b": true, "c": false, "d": true, "f": true, "g": true})]
    );

    // In a join's condition: every row is below 1000 days, 2 years 3 months too (810 days), so
    // 4 x 4 rows; compared field by field, the 27 months were above and 12 were left.
    let got = rows(
        &e,
        "WITH t(i) AS (VALUES (INTERVAL '2 years 3 months'), (INTERVAL '-1734799452 DAYS'), \
         (INTERVAL '13 days'), (INTERVAL '1 month')), \
         s(c) AS (SELECT INTERVAL 1000 DAY FROM t) \
         SELECT count(*) AS n FROM t JOIN s ON t.i < s.c",
    );
    assert_eq!(got, vec![json!({"n": 16})]);
}

/// A TIMESTAMP minus a TIMESTAMP is an INTERVAL of days and time, as in DuckDB; DataFusion's was
/// a DURATION (test/sql/types/interval/test_interval_addition.test:301).
#[test]
fn a_timestamp_difference_is_an_interval() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT CAST(timestamp '1993-01-01 00:00:00' - timestamp '1991-01-01 01:00:30' AS VARCHAR) \
         AS a, CAST(timestamp '1991-01-01 01:00:30' - timestamp '1993-01-01 00:00:00' AS VARCHAR) \
         AS b",
    );
    assert_eq!(
        got,
        vec![json!({"a": "730 days 22:59:30", "b": "-730 days -22:59:30"})]
    );
}

/// DuckDB holds an interval's time in microseconds, to 2562047788 hours; Arrow's nanoseconds stop
/// at 2562047. Past that it is refused by name rather than cut short
/// (test/sql/types/interval/interval_colon_time_overflow.test:44).
#[test]
fn an_interval_past_arrows_nanoseconds_is_refused() {
    let e = Engine::open_empty().unwrap();
    let err = error(&e, "SELECT '999999999:00:00'::INTERVAL");
    assert!(err.contains("not supported"), "{err}");
}

/// What DuckDB's binder refuses, refused (test/sql/types/numeric/float_precision.test:47, :52,
/// decimal/test_decimal.test:163, struct/struct_case_insensitivity.test:28,
/// type_constructor_error_location.test:30, list/recursive_unnest.test:103,
/// list/unnest_group_by.test:107, :122, nested/map/map_error.test:46). Each was answered.
#[test]
fn what_duckdbs_binder_refuses_is_an_error() {
    let e = Engine::open_empty().unwrap();
    for (sql, says) in [
        ("SELECT CAST(NULL AS FLOAT(0))", "at least 1 bit"),
        ("SELECT CAST(NULL AS FLOAT(54))", "less than 54 bits"),
        ("SELECT '0.1'::DECIMAL(0)", "between 1 and 38"),
        ("SELECT '1'::INTEGER(1000)", "syntax error"),
        (
            "SELECT {'hello': 3, 'HELLO': 4}",
            "Duplicate named argument",
        ),
        (
            "SELECT NULL::STRUCT(a INT, a INT)",
            "Duplicate struct entry name",
        ),
        (
            "SELECT UNNEST(UNNEST([[1, 2, 3]]))",
            "Nested UNNEST calls are not supported",
        ),
        (
            "SELECT unnest(['a', 'b']) AS tag, count(*) FROM range(1) GROUP BY ALL",
            "Cannot group on an UNNEST",
        ),
        (
            "SELECT count(*) FROM range(1) GROUP BY unnest({'a': 1, 'b': 2})",
            "UNNEST of struct cannot be used in GROUP BY",
        ),
        ("SELECT MAP(10, 12)", "No function matches"),
    ] {
        let err = error(&e, sql);
        assert!(err.contains(says), "{sql}: {err}");
    }
}

/// `FLOAT(p)` is DOUBLE from 25 bits, as in DuckDB; DataFusion made every `FLOAT(p)` a FLOAT
/// (test/sql/types/numeric/float_precision.test:21).
#[test]
fn a_float_of_25_bits_or_more_is_a_double() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT typeof(CAST(NULL AS FLOAT(24))) AS a, typeof(CAST(NULL AS FLOAT(25))) AS b, \
         typeof(CAST(NULL AS FLOAT(53))) AS c",
    );
    assert_eq!(
        got,
        vec![json!({"a": "FLOAT", "b": "DOUBLE", "c": "DOUBLE"})]
    );
}

/// Text cast to BLOB reads `\xAA` as one byte and a BLOB cast to text writes it back, as in DuckDB;
/// Arrow kept the four characters. A number has no cast to BLOB
/// (test/sql/types/blob/test_blob.test:12, test_blob_cast.test:18, :47, test_blob_function.test:44).
#[test]
fn blobs_cast_as_duckdb() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        concat!(
            r"SELECT '\x41\x5a'::BLOB::VARCHAR AS a, '\x5A\x5A'::BLOB = 'ZZ'::BLOB AS b, ",
            r"'\x20\x00\xFF'::BYTEA::VARCHAR AS c, ('\xFF'::BLOB || 'ZZ'::BYTEA)::VARCHAR AS d, ",
            r"'a''b\x5Cc'::BLOB::VARCHAR AS f, TRY_CAST('\xA' AS BLOB) AS g",
        ),
    );
    assert_eq!(
        got,
        vec![json!({
            "a": "AZ",
            "b": true,
            "c": r" \x00\xFF",
            "d": r"\xFFZZ",
            "f": r"a\x27b\x5Cc",
            "g": null,
        })]
    );
    for (sql, says) in [
        ("SELECT 1::BYTEA", "Unimplemented type for cast"),
        ("SELECT 1::bigint::BYTEA", "Unimplemented type for cast"),
        (r"SELECT '\xA'::BLOB", "Invalid hex escape code"),
    ] {
        let err = error(&e, sql);
        assert!(err.contains(says), "{sql}: {err}");
    }
}

/// `x op ANY(list)` and `x op ALL(list)` as DuckDB answers them: over the list's elements as a
/// subquery, so a NULL list has none (test/sql/types/nested/list/any_list.test:26, :41, :74, :103).
/// DataFusion answered `4 = ANY([1, 2, 3, NULL])` false and `1 = ANY(NULL)` NULL.
#[test]
fn quantified_comparisons_over_lists_as_duckdb() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT 4 = ANY([1, 2, 3, NULL]) AS a, 1 = ANY(NULL) AS b, 4 > ALL([1, 2, 3, NULL]) AS c, \
         1 = ALL([1, 2, 3, NULL]) AS d, 1 = ANY([1, NULL]) AS f, NULL = ANY([1]) AS g, \
         3 > ANY([5, NULL, 1]) AS h, 1 = ANY([]::INT[]) AS i, 1 = ALL([]::INT[]) AS j",
    );
    assert_eq!(
        got,
        vec![json!({
            "a": null, "b": false, "c": null, "d": false, "f": true, "g": null, "h": true,
            "i": false, "j": true,
        })]
    );
    // Over a column of lists, one with a NULL element and one without.
    let got = rows(
        &e,
        "SELECT 6 = ANY(l) AS a FROM (VALUES ([1, NULL, 3]), ([1, 2])) t(l) ORDER BY 1 NULLS LAST",
    );
    assert_eq!(got, vec![json!({"a": false}), json!({"a": null})]);
}

/// `list_contains` as DuckDB answers it: NULL for a NULL list or needle, false for an empty list,
/// and NULL elements do not make a miss NULL (test/sql/function/list/list_contains.test:211, :221).
#[test]
fn list_contains_as_duckdb() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT list_contains([], NULL) AS a, list_contains([1], NULL) AS b, \
         list_contains(NULL::INT[], 1) AS c, list_contains([NULL, 0], 1) AS d, \
         list_contains([NULL, 0], 0) AS f",
    );
    assert_eq!(
        got,
        vec![json!({"a": false, "b": null, "c": null, "d": false, "f": true})]
    );
}

/// A list of numbers has no cast to a list of BLOBs, as a number has none to a BLOB
/// (test/sql/types/nested/array/array_cast.test:72).
#[test]
fn a_list_of_numbers_does_not_cast_to_blobs() {
    let e = Engine::open_empty().unwrap();
    let err = error(&e, "SELECT [1, 2, 3]::BLOB[3]");
    assert!(err.contains("Unimplemented type for cast"), "{err}");
}

/// Text read as a DATE, TIME or TIMESTAMP as DuckDB reads it, and a DATE or TIME written as DuckDB
/// writes it (test/sql/types/date/date_try_cast.test:56, :73, test_bc_dates.test:31,
/// time/time_try_cast.test:16, :21, :72, time_parsing.test:11, :23,
/// timestamp/timestamp_try_cast.test:56, :92). Arrow read neither `(BC)` nor `/`, read `11` as 11
/// nanoseconds and `23:59:60` as midnight, and wrote `14:42:04.350`.
#[test]
fn dates_and_times_parse_and_print_as_duckdb() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT try_cast('1111-11-11 (bc)' AS DATE)::VARCHAR AS a, \
         try_cast('2004/02/29' AS DATE)::VARCHAR AS b, '-1000-01-01'::DATE::VARCHAR AS c, \
         try_cast('5881580-07-10' AS DATE)::VARCHAR AS d, try_cast('11' AS TIME) IS NULL AS f, \
         try_cast('11:' AS TIME)::VARCHAR AS g, try_cast('23:59:60' AS TIME) IS NULL AS h, \
         '14:42:04.35'::TIME::VARCHAR AS i, '14:42:04.999999999'::TIME::VARCHAR AS j, \
         try_cast('1111-11-11 11:11' AS TIMESTAMP)::VARCHAR AS k, \
         try_cast('290309-12-22 (BC) 00:00:00' AS TIMESTAMP)::VARCHAR AS l, \
         TRY_CAST('2020-01-01 garbage' AS DATE) AS m",
    );
    assert_eq!(
        got,
        vec![json!({
            "a": "1111-11-11 (BC)",
            "b": "2004-02-29",
            "c": "1001-01-01 (BC)",
            "d": "5881580-07-10",
            "f": true,
            "g": "11:00:00",
            "h": true,
            "i": "14:42:04.35",
            "j": "14:42:04.999999",
            "k": "1111-11-11 11:11:00",
            "l": "290309-12-22 (BC) 00:00:00",
            "m": null,
        })]
    );
    for (sql, says) in [
        ("SELECT '1'::TIME", "time field value out of range"),
        (
            "SELECT CAST('2020-01-01 garbage' AS DATE)",
            "invalid date field format",
        ),
        ("SELECT '5881580-07-10'::date + 1", "Date out of range"),
    ] {
        let err = error(&e, sql);
        assert!(err.contains(says), "{sql}: {err}");
    }
}

/// DuckDB's infinite DATE and TIMESTAMP have no value in Arrow's; they are refused by name, a
/// `TRY_CAST` too, rather than answered NULL (test/sql/types/date/date_try_cast.test:94, :130,
/// timestamp/timestamp_try_cast.test:102).
#[test]
fn infinite_dates_are_refused_by_name() {
    let e = Engine::open_empty().unwrap();
    for sql in [
        "SELECT try_cast('infinity' AS DATE)",
        "SELECT try_cast('-infinity' AS DATE)",
        "SELECT try_cast('infinity' AS TIMESTAMP)",
    ] {
        let err = error(&e, sql);
        assert!(err.contains("not supported"), "{sql}: {err}");
    }
}

/// `date_diff` over a date past what microseconds hold is refused, where it was NULL
/// (test/sql/function/date/date_diff_extreme_dates.test:7).
#[test]
fn date_diff_past_microseconds_is_refused() {
    let e = Engine::open_empty().unwrap();
    let err = error(
        &e,
        "SELECT datediff('week', DATE '-5877641-06-25', DATE '5881580-07-10')",
    );
    assert!(err.contains("not supported"), "{err}");
}

/// A float cast to BIGNUM rounds half to even, as DuckDB's does and as HUGEINT already did; it
/// rounded half away from zero (test/sql/types/bignum/test_bignum_from_double_rounding.test:5).
#[test]
fn a_float_to_bignum_rounds_half_to_even() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT 1.5::DOUBLE::BIGNUM::VARCHAR AS a, 2.5::DOUBLE::BIGNUM::VARCHAR AS b, \
         (-1.5)::DOUBLE::BIGNUM::VARCHAR AS c",
    );
    assert_eq!(got, vec![json!({"a": "2", "b": "2", "c": "-2"})]);
}

/// `^` is left-associative, as in DuckDB (test/sql/parser/test_operator_precedence.test:62):
/// `2 ^ 3 ^ 2` is 64, not 512, and `2 ^ 2 + 1` is 5 (#424).
#[test]
fn power_is_left_associative() {
    let e = Engine::open_empty().unwrap();
    let got = rows(&e, "SELECT 2 ^ 3 ^ 2 AS a, 2 ^ 2 + 1 AS b");
    assert_eq!(got[0]["a"].as_f64(), Some(64.0), "{got:?}");
    assert_eq!(got[0]["b"].as_f64(), Some(5.0), "{got:?}");
}

/// A DOUBLE past FLOAT's range is an error, and NULL under TRY_CAST, as in DuckDB (#424).
#[test]
fn double_past_float_range_errors() {
    let e = Engine::open_empty().unwrap();
    let err = error(&e, "SELECT CAST(1e300::DOUBLE AS FLOAT)");
    assert!(err.contains("out of range"), "{err}");
    let got = rows(&e, "SELECT TRY_CAST(1e300::DOUBLE AS FLOAT) AS a");
    assert_eq!(got, vec![json!({"a": null})]);
}

/// `list_sort` over INTERVALs orders by the normalized length, as ORDER BY does, and keeps the
/// values as they came (list/list_sort_interval.test:16-87, #420). Arrow sorted the three fields
/// one by one, so `31 days` came before `1 month`.
#[test]
fn list_sort_orders_intervals_normalized() {
    let e = Engine::open_empty().unwrap();
    let sorted = |list: &str, n: usize| -> Vec<Value> {
        let picks: Vec<String> = (1..=n)
            .map(|i| format!("({list})[{i}]::VARCHAR AS c{i}"))
            .collect();
        let row = rows(&e, &format!("SELECT {}", picks.join(", ")));
        (1..=n).map(|i| row[0][format!("c{i}")].clone()).collect()
    };
    let text = |v: &[&str]| -> Vec<Value> { v.iter().map(|s| json!(s)).collect() };
    let two = "INTERVAL '31 days', INTERVAL '1 month'";
    let neg = "INTERVAL '-31 days', INTERVAL '-1 month'";
    let nul = "INTERVAL '31 days', NULL, INTERVAL '1 month'";
    assert_eq!(
        sorted(&format!("list_sort([{two}])"), 2),
        text(&["1 month", "31 days"])
    );
    assert_eq!(
        sorted(&format!("list_reverse_sort([{two}])"), 2),
        text(&["31 days", "1 month"])
    );
    assert_eq!(
        sorted(&format!("list_sort([{two}], 'DESC')"), 2),
        text(&["31 days", "1 month"])
    );
    assert_eq!(
        sorted(&format!("list_sort([{nul}], 'ASC', 'NULLS FIRST')"), 3),
        vec![Value::Null, json!("1 month"), json!("31 days")]
    );
    assert_eq!(
        sorted(&format!("list_sort([{nul}], 'ASC', 'NULLS LAST')"), 3),
        vec![json!("1 month"), json!("31 days"), Value::Null]
    );
    assert_eq!(
        sorted(&format!("list_sort([{neg}])"), 2),
        text(&["-31 days", "-1 month"])
    );
    assert_eq!(
        sorted(&format!("list_sort([{neg}], 'DESC')"), 2),
        text(&["-1 month", "-31 days"])
    );
    // Equal under normalization: the values come back as given, in the order given.
    let tie = "INTERVAL '25 hours', INTERVAL '1 day 1 hour', INTERVAL '1500 minutes'";
    let want = text(&["25:00:00", "1 day 01:00:00", "25:00:00"]);
    assert_eq!(sorted(&format!("list_sort([{tie}])"), 3), want);
    assert_eq!(sorted(&format!("list_sort([{tie}], 'DESC')"), 3), want);
}

/// EXTRACT of an INTERVAL's microsecond and millisecond is its seconds and below, fraction kept
/// (interval/test_extract.test:104, :113, #420); DataFusion's came back whole seconds.
#[test]
fn interval_sub_second_parts_keep_their_fraction() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT EXTRACT(microsecond FROM i) AS us, EXTRACT(millisecond FROM i) AS ms \
         FROM (VALUES (INTERVAL '2066343400 microseconds'), (INTERVAL '42 days')) t(i)",
    );
    assert_eq!(
        got,
        vec![
            json!({"us": 26_343_400, "ms": 26_343}),
            json!({"us": 0, "ms": 0}),
        ]
    );
}

/// `concat` of a list is refused (test/sql/types/list/list_concat_null.test:26, :31). DataFusion's
/// `concat` wrote each list as text and joined them: `[42][43][][44][][45]`, and `42434445` for
/// lists of one. DuckDB's joins the lists, so the answer was wrong; `list_concat` and `||` answer,
/// and `concat` of text is as it was.
#[test]
fn concat_of_lists_is_refused_not_written_as_text() {
    let e = Engine::open_empty().unwrap();
    for sql in [
        "SELECT concat([42], [43], [], [44], [], [45])",
        "SELECT concat([42]::INT[1], [43]::INT[1], NULL::INT[1])",
        "SELECT concat('a', [1])",
    ] {
        let msg = error(&e, sql);
        assert!(
            msg.contains("concat of a list is not supported here"),
            "{sql}: {msg}"
        );
    }
    assert_eq!(
        rows(
            &e,
            "SELECT concat('a', 1, 'b') AS c, list_concat([1], [2])::VARCHAR AS l, concat([42])::VARCHAR AS one"
        ),
        vec![json!({"c": "a1b", "l": "[1, 2]", "one": "[42]"})]
    );
}

/// A STRUCT cast to field names that differ from the source's only in case is refused
/// (test/sql/types/struct/struct_named_cast.test:17). Arrow matched names exactly and filled the
/// field it did not find with NULL, `{'b': 84, 'A': NULL}` for `{'b': 84, 'A': [1, 2, 3]}`. A cast
/// by exact names answers as before.
#[test]
fn struct_cast_to_names_in_another_case_is_refused() {
    let e = Engine::open_empty().unwrap();
    let msg = error(
        &e,
        "SELECT {'a': ['1', '2', '3'], 'b': 84}::STRUCT(b INT, A INT[])",
    );
    assert!(
        msg.contains("differ from its own in case is not supported here"),
        "{msg}"
    );
    assert_eq!(
        rows(
            &e,
            "SELECT ({'a': 42, 'b': 84}::STRUCT(b INT, a INT)).b AS s"
        ),
        vec![json!({"s": 84})]
    );
}

/// test/sql/function: LPAD/RPAD with two arguments or an empty fill that must pad, arrays of
/// different sizes beside each other and `contains(NULL, NULL)` are refused; `%` of two DECIMALs
/// is typed as DuckDB types it.
#[test]
fn function_edge_cases_answer_or_refuse_as_duckdb() {
    let e = Engine::open_empty().unwrap();
    for sql in [
        "SELECT LPAD(1, 2)",
        "SELECT RPAD('Hello', 10, '')",
        "SELECT LPAD('Hello', 10, '')",
        "SELECT greatest([5,9]::INT[2], [1,2,3]::INT[3])",
        "SELECT list_append([[1]::INT[1]], [9,8]::INT[2])",
        "SELECT contains(NULL, NULL)",
    ] {
        error(&e, sql);
    }
    assert_eq!(
        rows(
            &e,
            "SELECT LPAD('Base', 2, '') AS p, typeof(10.0 % 2.0) AS t, typeof(10.5::DECIMAL(4,1) % 3::DECIMAL(2,0)) AS u"
        ),
        vec![json!({"p": "Ba", "t": "DECIMAL(3,1)", "u": "DECIMAL(4,1)"})]
    );
}

#[test]
fn quantified_projection_across_null_batches() {
    use arrow::{
        array::Int32Array,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use std::sync::Arc;

    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, true)]));
    for tail in [None, Some(7), Some(8)] {
        let mut chunks = vec![vec![None; 4096], vec![None; 4096], vec![tail]];
        for reverse in [false, true] {
            if reverse {
                chunks.reverse();
            }
            let mut e = Engine::open_empty().unwrap();
            let batches = chunks
                .iter()
                .map(|chunk| {
                    RecordBatch::try_new(
                        schema.clone(),
                        vec![Arc::new(Int32Array::from(chunk.clone()))],
                    )
                    .unwrap()
                })
                .collect();
            e.register_batch("quantified_rhs", batches).unwrap();
            for lhs in [None, Some(7), Some(9)] {
                for any in [true, false] {
                    // Fold SQL OR/AND without using the engine's quantified-comparison code.
                    let expected = chunks.iter().flatten().fold(Some(!any), |acc, rhs| {
                        let comparison = lhs.zip(*rhs).map(|(l, r)| l == r);
                        match (acc, comparison) {
                            (Some(true), _) | (_, Some(true)) if any => Some(true),
                            (Some(false), _) | (_, Some(false)) if !any => Some(false),
                            (Some(a), Some(b)) => Some(if any { a || b } else { a && b }),
                            _ => None,
                        }
                    });
                    let lhs_sql = lhs.map_or_else(|| "NULL::INT".to_owned(), |v| v.to_string());
                    let quantifier = if any { "ANY" } else { "ALL" };
                    let predicate =
                        format!("{lhs_sql} = {quantifier}(SELECT v FROM quantified_rhs)");
                    let sql = format!(
                        "SELECT CASE WHEN ({predicate}) THEN 1 WHEN NOT ({predicate}) THEN 0 ELSE -1 END AS c, NOT ({predicate}) AS n, ({predicate}) IS UNKNOWN AS u"
                    );
                    assert_eq!(
                        rows(&e, &sql),
                        vec![json!({
                            "c": expected.map_or(-1, i32::from),
                            "n": expected.map(|v| !v),
                            "u": expected.is_none(),
                        })],
                        "tail={tail:?}, reverse={reverse}, {sql}"
                    );
                }
            }
        }
    }
}
