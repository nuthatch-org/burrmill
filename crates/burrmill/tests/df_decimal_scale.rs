//! A DECIMAL's width and scale as written (#476). DataFusion narrowed the width to a `u8` and the
//! scale to an `i8` before checking either, so `DECIMAL(10,255)` became scale -1, `DECIMAL(10,256)`
//! scale 0 and `DECIMAL(266,2)` `DECIMAL(10,2)`. `to_json` of one panicked, and `div`, a cast and
//! `sum` answered values a power of ten out. Each is refused at bind time now, with and without
//! strict decimals, and what is in range still answers.

use burrmill::Engine;

fn engines() -> [(&'static str, Engine); 2] {
    let strict = Engine::builder().open().unwrap();
    strict.set_strict_decimals(true);
    [
        ("default", Engine::builder().open().unwrap()),
        ("strict", strict),
    ]
}

/// The single value `sql` answers, as text, or the refusal.
fn one(e: &Engine, sql: &str) -> Result<String, String> {
    let b = e.sql(sql).map_err(|e| e.to_string())?;
    Ok(arrow::util::display::array_value_to_string(b[0].column(0), 0).unwrap())
}

const NEGATIVE: &str = "DECIMAL type scale cannot be negative";
const PAST_WIDTH: &str = "DECIMAL type scale cannot be greater than width";
const WIDTH: &str = "DECIMAL type width must be between 1 and 76";

const COLUMN: &str = "(VALUES (150), (250)) v(y)";

#[test]
fn an_out_of_range_width_or_scale_is_refused_by_name() {
    let column = format!("FROM {COLUMN}");
    let cases = [
        // Each answered before: "00", "1", "1.00" as DECIMAL(10,2), "10", "15" for 150 / 1.
        ("SELECT CAST(1 AS DECIMAL(10,255))", PAST_WIDTH),
        ("SELECT CAST(1 AS DECIMAL(10,256))", PAST_WIDTH),
        ("SELECT CAST(1 AS DECIMAL(10,-1))", NEGATIVE),
        ("SELECT CAST(1 AS DECIMAL(266,2))", WIDTH),
        (
            "SELECT CAST(CAST(15 AS DECIMAL(10,255)) AS INTEGER)",
            PAST_WIDTH,
        ),
        ("SELECT TRY_CAST(1 AS DECIMAL(10,255))", PAST_WIDTH),
        ("SELECT 1::NUMERIC(10,255)", PAST_WIDTH),
        ("SELECT DECIMAL(10,255) '1'", PAST_WIDTH),
        // Panicked: `to_json` read scale -1 as a width of 2^64.
        ("SELECT to_json(CAST(1 AS DECIMAL(10,255)))", PAST_WIDTH),
        ("SELECT to_json(CAST(1 AS DECIMAL(10,-1)))", NEGATIVE),
        // In a nested type, at any level.
        ("SELECT CAST([1] AS DECIMAL(10,255)[])", PAST_WIDTH),
        ("SELECT CAST(NULL AS STRUCT(a DECIMAL(3,4)))", PAST_WIDTH),
        // Refused before, in DataFusion's words; DuckDB's now.
        ("SELECT CAST('0.1' AS DECIMAL(3,4))", PAST_WIDTH),
        ("SELECT CAST(1 AS DECIMAL(10,128))", PAST_WIDTH),
        ("SELECT CAST(1 AS DECIMAL(77,2))", WIDTH),
    ];
    let over_column = [
        (
            format!(
                "SELECT div(CAST(y AS DECIMAL(10,255)), CAST(1 AS DECIMAL(10,0)), 0, 'half_even') {column}"
            ),
            PAST_WIDTH,
        ),
        (
            format!("SELECT sum(CAST(y AS DECIMAL(10,255))) {column}"),
            PAST_WIDTH,
        ),
        (
            format!("SELECT CAST(y AS DECIMAL(10,250)) {column}"),
            PAST_WIDTH,
        ),
    ];
    for (mode, e) in engines() {
        let all = cases
            .iter()
            .map(|(sql, says)| (sql.to_string(), *says))
            .chain(over_column.iter().cloned());
        for (sql, says) in all {
            match one(&e, &sql) {
                Ok(v) => panic!("{mode}: {sql} answered {v}"),
                Err(m) => assert!(
                    m.contains("Binder Error") && m.contains(says),
                    "{mode}: {sql}: {m}"
                ),
            }
        }
    }
}

#[test]
fn a_width_and_scale_in_range_still_answer() {
    let cases = [
        ("SELECT CAST(1 AS DECIMAL(10,10))", Err("too large")),
        ("SELECT CAST(0.5 AS DECIMAL(10,10))", Ok("0.5000000000")),
        ("SELECT CAST(1 AS DECIMAL(39,2))", Ok("1.00")),
        ("SELECT CAST(1 AS DECIMAL(5))", Ok("1")),
        ("SELECT to_json(CAST(1.5 AS DECIMAL(38,37)))", Ok("1.5")),
        ("SELECT to_json(CAST(-0.25 AS DECIMAL(38,38)))", Ok("-0.25")),
    ];
    for (mode, e) in engines() {
        for (sql, want) in cases {
            match (one(&e, sql), want) {
                (Ok(v), Ok(w)) => assert_eq!(v, w, "{mode}: {sql}"),
                (Err(m), Err(w)) => assert!(m.contains(w), "{mode}: {sql}: {m}"),
                (got, _) => panic!("{mode}: {sql}: {got:?}"),
            }
        }
    }
}

/// `burrmill_round_int` doubled a remainder of a DECIMAL(38,38), past `i128`.
#[test]
fn a_38_digit_fraction_rounds_to_a_whole_number() {
    let e = Engine::builder().open().unwrap();
    for (sql, want) in [
        ("SELECT CAST(CAST(0.9 AS DECIMAL(38,38)) AS INTEGER)", "1"),
        ("SELECT CAST(CAST(-0.5 AS DECIMAL(38,38)) AS BIGINT)", "-1"),
        ("SELECT CAST(CAST(0.4 AS DECIMAL(38,38)) AS INTEGER)", "0"),
    ] {
        assert_eq!(one(&e, sql).unwrap(), want, "{sql}");
    }
}

/// A DECIMAL whose scale is its width is written without the leading zero, as DuckDB writes it
/// (#419); one with an integer digit keeps it.
#[test]
fn a_decimal_with_no_integer_digit_is_written_without_a_zero() {
    let e = Engine::builder().open().unwrap();
    for (sql, want) in [
        ("SELECT '0.1'::DECIMAL(3, 3)::VARCHAR", ".100"),
        ("SELECT '-0.1'::DECIMAL(3, 3)::VARCHAR", "-.100"),
        ("SELECT '0.1'::DECIMAL(4, 3)::VARCHAR", "0.100"),
        ("SELECT '0'::DECIMAL(3, 3)::VARCHAR", ".000"),
    ] {
        assert_eq!(one(&e, sql).unwrap(), want, "{sql}");
    }
}
