//! `date_part` with named parameters (#428): DuckDB's are `part` and `ts`, in either order.

use burrmill::Engine;

fn one(sql: &str) -> Result<String, String> {
    let engine = Engine::open_empty().unwrap();
    let got = engine.sql(sql).map_err(|e| e.to_string())?;
    let rows = burrmill::df::encode::rows(&got[0]).unwrap();
    Ok(rows[0]["v"].to_string())
}

#[test]
fn both_parameters_named_in_either_order_read_as_positional() {
    for q in [
        "SELECT date_part(part := 'year', ts := TIMESTAMP '2024-05-06 07:08:09') AS v",
        "SELECT date_part(ts := TIMESTAMP '2024-05-06 07:08:09', part := 'year') AS v",
        "SELECT datepart(ts := DATE '2024-05-06', part := 'year') AS v",
    ] {
        assert_eq!(one(q), Ok("2024".to_string()), "{q}");
    }
}

#[test]
fn a_lone_or_unknown_name_still_fails() {
    for q in [
        "SELECT date_part('year', ts := DATE '2024-05-06') AS v",
        "SELECT date_part(part := 'year', when := DATE '2024-05-06') AS v",
        "SELECT date_part(part := 'year', part := 'month') AS v",
    ] {
        assert!(one(q).is_err(), "{q}");
    }
}
