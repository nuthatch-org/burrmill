//! TABLESAMPLE (#428): DuckDB samples; Burrmill does not, and must refuse rather than return every row.

use burrmill::Engine;

fn sql(sql: &str) -> Result<usize, String> {
    let engine = Engine::open_empty().unwrap();
    engine
        .sql(sql)
        .map(|b| b.iter().map(|b| b.num_rows()).sum())
        .map_err(|e| e.to_string())
}

#[test]
fn a_sampled_table_function_is_refused_not_read_whole() {
    for q in [
        "SELECT count(*) FROM range(1000) TABLESAMPLE BERNOULLI(50 PERCENT) REPEATABLE(42)",
        "SELECT count(*) FROM range(1000) USING SAMPLE 10%",
        "SELECT count(*) FROM (SELECT * FROM range(1000)) TABLESAMPLE SYSTEM (10 PERCENT)",
        "SELECT count(*) FROM (VALUES (1), (2)) v(x) TABLESAMPLE (1 ROWS)",
    ] {
        let got = sql(q);
        assert!(got.is_err(), "{q} answered {got:?}");
    }
}

#[test]
fn an_unsampled_read_is_unchanged() {
    assert_eq!(sql("SELECT count(*) FROM range(1000)"), Ok(1));
}
