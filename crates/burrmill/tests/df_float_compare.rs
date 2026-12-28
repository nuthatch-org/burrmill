//! A FLOAT compared with a decimal literal or a DECIMAL column compares as FLOAT, not DOUBLE, as
//! DuckDB 2.0.1 does. `f` holding 0.1 widened to DOUBLE is 0.10000000149, so `f = 0.1` matched no
//! row; DuckDB casts the decimal side to FLOAT instead. The same comparison appears in CASE, JOIN
//! and IN, and the list forms must not cast a FLOAT into a DECIMAL (which overflowed on NaN/inf).

use burrmill::Engine;
use serde_json::{Value, json};

fn rows(e: &Engine, sql: &str) -> Vec<Value> {
    e.sql(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .collect()
}

/// Eight rows: 0.1, 0.2, 0.3, 1/3, NaN, inf, -inf, NULL, with a DECIMAL companion column.
const T: &str = "(VALUES \
     (1, CAST(0.1 AS FLOAT), CAST(0.10 AS DECIMAL(10,2))), \
     (2, CAST(0.2 AS FLOAT), CAST(0.20 AS DECIMAL(10,2))), \
     (3, CAST(0.3 AS FLOAT), CAST(0.30 AS DECIMAL(10,2))), \
     (4, CAST(0.33333334 AS FLOAT), CAST(0.333333 AS DECIMAL(10,6))), \
     (5, CAST('nan' AS FLOAT), CAST(0.10 AS DECIMAL(10,2))), \
     (6, CAST('inf' AS FLOAT), CAST(0.10 AS DECIMAL(10,2))), \
     (7, -CAST('inf' AS FLOAT), CAST(0.10 AS DECIMAL(10,2))), \
     (8, CAST(NULL AS FLOAT), CAST(NULL AS DECIMAL(10,2)))) t(id, f, d)";

/// The reported fault: a FLOAT column holding 0.1 equals the decimal literal 0.1, a DECIMAL
/// column, and ordered comparisons agree with DuckDB; NULL stays NULL and NaN/infinity compare as
/// DuckDB orders them (NaN above every number).
#[test]
fn float_compares_with_decimal_as_float() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        &format!(
            "SELECT id, f = 0.1 AS eq_lit, f = CAST(0.1 AS DECIMAL(10,2)) AS eq_dec_lit, \
             f = d AS eq_dec, f < 0.15 AS lt, f <= 0.1 AS le, f > 0.05 AS gt, f >= 0.1 AS ge, \
             f = CAST(NULL AS FLOAT) AS eq_null FROM {T} ORDER BY id"
        ),
    );
    assert_eq!(
        got,
        vec![
            json!({"id": 1, "eq_lit": true, "eq_dec_lit": true, "eq_dec": true, "lt": true, "le": true, "gt": true, "ge": true, "eq_null": null}),
            json!({"id": 2, "eq_lit": false, "eq_dec_lit": false, "eq_dec": true, "lt": false, "le": false, "gt": true, "ge": true, "eq_null": null}),
            json!({"id": 3, "eq_lit": false, "eq_dec_lit": false, "eq_dec": true, "lt": false, "le": false, "gt": true, "ge": true, "eq_null": null}),
            json!({"id": 4, "eq_lit": false, "eq_dec_lit": false, "eq_dec": false, "lt": false, "le": false, "gt": true, "ge": true, "eq_null": null}),
            json!({"id": 5, "eq_lit": false, "eq_dec_lit": false, "eq_dec": false, "lt": false, "le": false, "gt": true, "ge": true, "eq_null": null}),
            json!({"id": 6, "eq_lit": false, "eq_dec_lit": false, "eq_dec": false, "lt": false, "le": false, "gt": true, "ge": true, "eq_null": null}),
            json!({"id": 7, "eq_lit": false, "eq_dec_lit": false, "eq_dec": false, "lt": true, "le": true, "gt": false, "ge": false, "eq_null": null}),
            json!({"id": 8, "eq_lit": null, "eq_dec_lit": null, "eq_dec": null, "lt": null, "le": null, "gt": null, "ge": null, "eq_null": null}),
        ]
    );
    let got = rows(&e, &format!("SELECT count(*) AS n FROM {T} WHERE f = 0.1"));
    assert_eq!(got, vec![json!({"n": 1})]);
    let got = rows(&e, &format!("SELECT count(*) AS n FROM {T} WHERE f = d"));
    assert_eq!(got, vec![json!({"n": 3})]);
}

/// CASE (searched and simple), IN lists and BETWEEN compare a FLOAT with decimal bounds as FLOAT,
/// including NULL, NaN and infinity; a FLOAT is not cast into a DECIMAL for the list.
#[test]
fn float_in_between_and_case_compare_as_float() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        &format!(
            "SELECT id, f IN (0.1, 0.2) AS in_dec, f IN (1, 2) AS in_int, \
             f IN (0.1, 1) AS in_mix, f BETWEEN 0.05 AND 0.15 AS bt, \
             CASE WHEN f = 0.1 THEN 1 ELSE 0 END AS case_search, \
             CASE f WHEN 0.1 THEN 1 ELSE 0 END AS case_simple FROM {T} ORDER BY id"
        ),
    );
    assert_eq!(
        got,
        vec![
            json!({"id": 1, "in_dec": true, "in_int": false, "in_mix": true, "bt": true, "case_search": 1, "case_simple": 1}),
            json!({"id": 2, "in_dec": true, "in_int": false, "in_mix": false, "bt": false, "case_search": 0, "case_simple": 0}),
            json!({"id": 3, "in_dec": false, "in_int": false, "in_mix": false, "bt": false, "case_search": 0, "case_simple": 0}),
            json!({"id": 4, "in_dec": false, "in_int": false, "in_mix": false, "bt": false, "case_search": 0, "case_simple": 0}),
            json!({"id": 5, "in_dec": false, "in_int": false, "in_mix": false, "bt": false, "case_search": 0, "case_simple": 0}),
            json!({"id": 6, "in_dec": false, "in_int": false, "in_mix": false, "bt": false, "case_search": 0, "case_simple": 0}),
            json!({"id": 7, "in_dec": false, "in_int": false, "in_mix": false, "bt": false, "case_search": 0, "case_simple": 0}),
            json!({"id": 8, "in_dec": null, "in_int": null, "in_mix": null, "bt": null, "case_search": 0, "case_simple": 0}),
        ]
    );
    let got = rows(
        &e,
        "SELECT id, f IN (0.1, CAST(NULL AS DECIMAL(10,2))) AS in_null, \
         f NOT IN (0.1, 0.2) AS not_in FROM (VALUES (1, CAST(0.1 AS FLOAT)), \
         (2, CAST(0.2 AS FLOAT)), (3, CAST('nan' AS FLOAT)), (4, CAST(NULL AS FLOAT))) t(id, f) \
         ORDER BY id",
    );
    assert_eq!(
        got,
        vec![
            json!({"id": 1, "in_null": true, "not_in": false}),
            json!({"id": 2, "in_null": null, "not_in": false}),
            json!({"id": 3, "in_null": null, "not_in": true}),
            json!({"id": 4, "in_null": null, "not_in": null}),
        ]
    );
}

/// A JOIN between a FLOAT key and a DECIMAL key matches on 0.1 and 0.2 (DuckDB 2.0.1's answer),
/// counting each matching pair and never matching NULL, NaN or infinity.
#[test]
fn float_joins_a_decimal_column_as_float() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT a.id AS id FROM (VALUES (1, CAST(0.1 AS FLOAT)), (2, CAST(0.2 AS FLOAT)), \
         (3, CAST(0.3 AS FLOAT)), (4, CAST('nan' AS FLOAT)), (5, CAST('inf' AS FLOAT)), \
         (6, CAST(NULL AS FLOAT))) a(id, f) JOIN (VALUES (CAST(0.10 AS DECIMAL(10,2))), \
         (CAST(0.10 AS DECIMAL(10,2))), (CAST(0.20 AS DECIMAL(10,2)))) b(c) ON a.f = b.c \
         ORDER BY a.id",
    );
    assert_eq!(
        got,
        vec![json!({"id": 1}), json!({"id": 1}), json!({"id": 2})]
    );
    let got = rows(
        &e,
        "SELECT count(*) AS n FROM (VALUES (CAST(0.1 AS FLOAT)), (CAST(0.2 AS FLOAT)), \
         (CAST(0.3 AS FLOAT)), (CAST('nan' AS FLOAT)), (CAST('inf' AS FLOAT)), \
         (CAST(NULL AS FLOAT))) a(f) JOIN (VALUES (CAST(0.10 AS DECIMAL(10,2))), \
         (CAST(0.20 AS DECIMAL(10,2)))) b(c) ON a.f = b.c",
    );
    assert_eq!(got, vec![json!({"n": 2})]);
}

/// Explicit casts agree with DuckDB 2.0.1: a DECIMAL cast of 0.1 compares equal to FLOAT 0.1,
/// while a DOUBLE cast does not; result types are the ones DuckDB gives.
#[test]
fn float_explicit_casts_and_types_match_duckdb() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        &format!(
            "SELECT id, f = CAST(0.1 AS DECIMAL(14,6)) AS dec_cast, \
             f = CAST(0.1 AS DOUBLE) AS dbl, f = CAST(0.1 AS FLOAT) AS flt \
             FROM {T} ORDER BY id"
        ),
    );
    assert_eq!(
        got,
        vec![
            json!({"id": 1, "dec_cast": true, "dbl": false, "flt": true}),
            json!({"id": 2, "dec_cast": false, "dbl": false, "flt": false}),
            json!({"id": 3, "dec_cast": false, "dbl": false, "flt": false}),
            json!({"id": 4, "dec_cast": false, "dbl": false, "flt": false}),
            json!({"id": 5, "dec_cast": false, "dbl": false, "flt": false}),
            json!({"id": 6, "dec_cast": false, "dbl": false, "flt": false}),
            json!({"id": 7, "dec_cast": false, "dbl": false, "flt": false}),
            json!({"id": 8, "dec_cast": null, "dbl": null, "flt": null}),
        ]
    );
    let got = rows(
        &e,
        "SELECT id, f = CAST(f AS DECIMAL(14,6)) AS self_cast FROM \
         (VALUES (1, CAST(0.1 AS FLOAT)), (2, CAST(0.2 AS FLOAT)), \
         (3, CAST(0.33333334 AS FLOAT))) t(id, f) ORDER BY id",
    );
    assert_eq!(
        got,
        vec![
            json!({"id": 1, "self_cast": true}),
            json!({"id": 2, "self_cast": true}),
            json!({"id": 3, "self_cast": false}),
        ]
    );
    let got = rows(
        &e,
        "SELECT typeof(CAST(0.1 AS FLOAT)) AS tf, typeof(0.1) AS td, \
         typeof(CAST(0.1 AS DECIMAL(10,2))) AS tdc, \
         typeof(CAST(0.1 AS FLOAT) = 0.1) AS teq, \
         typeof(CAST(0.1 AS FLOAT) IN (0.1)) AS tin, \
         typeof(CAST(0.1 AS FLOAT) BETWEEN 0.05 AND 0.15) AS tbt, \
         typeof(CAST(0.1 AS FLOAT) + 0.1) AS tadd",
    );
    assert_eq!(
        got,
        vec![json!({
            "tf": "FLOAT",
            "td": "DECIMAL(2,1)",
            "tdc": "DECIMAL(10,2)",
            "teq": "BOOLEAN",
            "tin": "BOOLEAN",
            "tbt": "BOOLEAN",
            "tadd": "FLOAT",
        })]
    );
    let got = rows(
        &e,
        "SELECT CAST('nan' AS FLOAT) = CAST('nan' AS FLOAT) AS nan_eq, \
         CAST('nan' AS FLOAT) = 0.1 AS nan_lit, \
         CAST('nan' AS FLOAT) = CAST(0.1 AS DECIMAL(10,2)) AS nan_dec, \
         CAST('nan' AS FLOAT) BETWEEN 0.05 AND 0.15 AS nan_bt, \
         CAST('inf' AS FLOAT) = 0.1 AS inf_eq, \
         -CAST('inf' AS FLOAT) = 0.1 AS ninf_eq, \
         CAST('inf' AS FLOAT) = CAST('inf' AS FLOAT) AS inf_self",
    );
    assert_eq!(
        got,
        vec![json!({
            "nan_eq": true,
            "nan_lit": false,
            "nan_dec": false,
            "nan_bt": false,
            "inf_eq": false,
            "ninf_eq": false,
            "inf_self": true,
        })]
    );
}
