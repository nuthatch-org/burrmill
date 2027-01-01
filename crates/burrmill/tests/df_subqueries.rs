//! Scalar subquery cardinality, including across input batches.

use burrmill::Engine;
use serde_json::{Value, json};

fn rows(sql: &str) -> Vec<Value> {
    let engine = Engine::open_empty().unwrap();
    let got = engine.sql(sql).unwrap_or_else(|e| panic!("{sql}\n{e}"));
    got.iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .collect()
}

#[test]
fn an_empty_scalar_subquery_is_null_even_over_a_non_nullable_column() {
    assert_eq!(
        rows(
            "WITH s AS (SELECT true AS p WHERE false) SELECT coalesce((SELECT p FROM s), false) AS x"
        ),
        vec![json!({"x": false})]
    );
    assert_eq!(
        rows(
            "WITH s AS (SELECT true AS p WHERE false), n AS (SELECT CAST(NULL AS BOOLEAN) AS q) \
              SELECT (SELECT p FROM s) IS NULL AS x, (SELECT p FROM s), (SELECT q FROM n)"
        ),
        vec![json!({"x": true, "p": null, "q": null})]
    );
    let sql = "WITH a(v) AS (VALUES (1)), \
               s AS (SELECT coalesce((SELECT true FROM a WHERE v > 5 ORDER BY v DESC LIMIT 1), false) AS p \
                     WHERE EXISTS (SELECT 1 FROM a WHERE v > 5)) \
               SELECT coalesce((SELECT p FROM s), false) AS x, coalesce((SELECT true FROM a WHERE v > 5), false) AS y";
    assert_eq!(rows(sql), vec![json!({"x": false, "y": false})]);
}

const POOLS: &str = "WITH pool(id, liquidity) AS (VALUES ('0xaaa', 5), ('0xbbb', 6), ('0xbbb', 8)), \
                     swap(id, pool) AS (VALUES ('s1', '0xaaa'), ('s2', '0xaaa'), ('s3', '0xaaa'), ('s4', '0xbbb'), ('s5', '0xccc'))";

/// A to-one lookup, as nuthatch's GraphQL compiles a relation: not aggregated, one row or none.
#[test]
fn a_correlated_lookup_that_is_not_aggregated_takes_its_one_row() {
    assert_eq!(
        rows(&format!(
            "{POOLS} SELECT c.id, (SELECT p.liquidity FROM pool p WHERE p.id = c.pool) AS l \
             FROM swap c WHERE c.pool <> '0xbbb' ORDER BY 1"
        )),
        vec![
            json!({"id": "s1", "l": 5}),
            json!({"id": "s2", "l": 5}),
            json!({"id": "s3", "l": 5}),
            json!({"id": "s5", "l": null}),
        ]
    );
    let nested = format!(
        "{POOLS} SELECT b.id, coalesce((SELECT to_json(list(t.s)) FROM (SELECT struct_pack(\"id\" := c.id, \
         \"pool\" := (SELECT struct_pack(\"id\" := p.id, \"liquidity\" := p.liquidity) FROM pool p WHERE p.id = c.pool)) AS s \
         FROM swap c WHERE c.pool = b.id ORDER BY c.id LIMIT 1 OFFSET 1) t), '[]') AS l FROM pool b WHERE b.id = '0xaaa'"
    );
    assert_eq!(
        rows(&nested),
        vec![
            json!({"id": "0xaaa", "l": "[{\"id\":\"s2\",\"pool\":{\"id\":\"0xaaa\",\"liquidity\":5}}]"})
        ]
    );
}

#[test]
fn a_lookup_finding_two_rows_fails_as_duckdb_does() {
    let sql = format!(
        "{POOLS} SELECT c.id, (SELECT p.liquidity FROM pool p WHERE p.id = c.pool) AS l FROM swap c"
    );
    let e = Engine::open_empty()
        .unwrap()
        .sql(&sql)
        .expect_err("0xbbb has two rows")
        .to_string();
    assert!(
        e.contains("More than one row returned by a subquery"),
        "{e}"
    );
}

#[test]
fn a_late_correlated_duplicate_fails_in_either_input_order() {
    use std::sync::Arc;

    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};

    const BATCH: usize = 8192;
    const KEY: i64 = BATCH as i64;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    for reverse in [false, true] {
        let mut engine = Engine::open_empty_budgeted(burrmill::Budget {
            memory_bytes: 64 << 20,
            threads: 1,
            spill: None,
        })
        .unwrap();
        let mut ids: Vec<i64> = (0..=2 * KEY).collect();
        if reverse {
            ids.reverse();
        }
        // The middle key stays beyond the first batch in both orders.
        assert_eq!(ids[BATCH], KEY);
        let batches = ids
            .chunks(BATCH)
            .map(|chunk| {
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(Int64Array::from(chunk.to_vec()))],
                )
                .unwrap()
            })
            .collect();
        engine.register_batch("outer_keys", batches).unwrap();
        let scanned = engine.sql("SELECT id FROM outer_keys").unwrap();
        assert_eq!(scanned[0].num_rows(), BATCH);
        assert!(
            !burrmill::df::encode::rows(&scanned[0])
                .unwrap()
                .iter()
                .any(|row| row["id"] == json!(KEY))
        );

        for matches in 0..=2 {
            let sql = format!(
                "WITH inner_rows(id, v) AS (VALUES ({KEY}, 10), ({KEY}, 20)) \
                 SELECT o.id, (SELECT i.v FROM inner_rows i \
                 WHERE i.id = o.id AND i.v <= {}) AS v FROM outer_keys o ORDER BY o.id",
                matches * 10
            );
            let result = engine.sql(&sql);
            if matches == 2 {
                let error = result
                    .expect_err("the middle key has two matches")
                    .to_string();
                assert!(
                    error.contains("More than one row returned by a subquery"),
                    "reverse={reverse}: {error}"
                );
            } else {
                let actual: Vec<Value> = result
                    .unwrap()
                    .iter()
                    .flat_map(|batch| burrmill::df::encode::rows(batch).unwrap())
                    .collect();
                let expected: Vec<Value> = (0..=2 * KEY)
                    .map(|id| {
                        let v = (matches == 1 && id == KEY).then_some(10);
                        json!({"id": id, "v": v})
                    })
                    .collect();
                assert_eq!(actual, expected, "reverse={reverse}, matches={matches}");
            }
        }
    }
}
