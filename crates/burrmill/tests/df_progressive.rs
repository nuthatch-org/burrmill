//! A filter evaluates conjuncts progressively (`df/progressive.rs`): a row an earlier conjunct
//! rejects is not given to a later one, nulls are not true, and a conjunct that can fail is left
//! in the original `FilterExec`.

use std::sync::Arc;

use arrow::array::{Date32Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use burrmill::Engine;
use serde_json::json;

fn engine() -> Engine {
    Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 64 << 20,
        threads: 1,
        spill: None,
    })
    .unwrap()
}

fn table(e: &mut Engine, name: &str, batch: RecordBatch) {
    e.register_batch(name, vec![batch]).unwrap();
}

fn query(e: &Engine, sql: &str) -> Vec<serde_json::Value> {
    e.sql(sql)
        .unwrap_or_else(|err| panic!("{sql}\n{err}"))
        .into_iter()
        .flat_map(|b| burrmill::df::encode::rows(&b).unwrap())
        .collect()
}

fn plan(e: &Engine, sql: &str) -> String {
    query(e, &format!("EXPLAIN {sql}"))
        .into_iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join("\n")
}

fn ints(name: &str, nullable: bool, values: Vec<Option<i64>>) -> (Arc<Field>, Arc<Int64Array>) {
    (
        Arc::new(Field::new(name, DataType::Int64, nullable)),
        Arc::new(Int64Array::from(values)),
    )
}

#[test]
fn nulls_are_not_kept_and_the_conjunction_matches_each_row() {
    let mut e = engine();
    let (a, av) = ints(
        "a",
        true,
        vec![Some(1), None, Some(2), Some(0), None, Some(5), Some(-1)],
    );
    let (b, bv) = ints(
        "b",
        true,
        vec![Some(1), Some(4), None, Some(3), None, Some(-1), Some(8)],
    );
    let schema = Arc::new(Schema::new(vec![a, b]));
    let batch = RecordBatch::try_new(schema, vec![av, bv]).unwrap();
    table(&mut e, "t", batch);
    let sql = "SELECT a, b FROM t WHERE a > 0 AND b > 0 AND a < 10 ORDER BY a";
    assert!(
        plan(&e, sql).contains("ProgressiveFilterExec"),
        "a safe conjunction of three comparisons is evaluated progressively"
    );
    assert_eq!(query(&e, sql), vec![json!({"a": 1, "b": 1})]);
}

#[test]
fn two_cheap_comparisons_stay_in_filter_exec() {
    let mut e = engine();
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let a: Vec<i64> = (0..1_000).collect();
    table(
        &mut e,
        "t",
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(a))]).unwrap(),
    );
    // Q14's month of `l_shipdate`: two bounds, the first keeping about half the rows.
    let sql = "SELECT count(*) AS c FROM t WHERE a >= 400 AND a < 420";
    let explained = plan(&e, sql);
    assert!(
        !explained.contains("ProgressiveFilterExec"),
        "two comparisons stay in FilterExec\n{explained}"
    );
    assert!(explained.contains("FilterExec"), "{explained}");
    assert_eq!(query(&e, sql), vec![json!({"c": 20})]);
}

#[test]
fn an_empty_batch_and_a_batch_that_keeps_nothing_return_no_rows() {
    let mut e = engine();
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("m", DataType::Int64, false),
    ]));
    let empty = RecordBatch::new_empty(schema.clone());
    let n: Vec<i64> = (0..5_000).collect();
    let m: Vec<i64> = n.iter().map(|x| x % 7).collect();
    let data = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(n.clone())),
            Arc::new(Int64Array::from(m)),
        ],
    )
    .unwrap();
    // An empty batch on either side of the rows. Several batches, so the order can adapt.
    e.register_batch("t", vec![empty.clone(), data, empty])
        .unwrap();
    assert_eq!(
        query(&e, "SELECT count(*) AS c FROM t WHERE n > 10000 AND m = 0"),
        vec![json!({"c": 0})]
    );
    let rows = (0..5_000)
        .filter(|n| *n > 10 && *n < 4_000 && n % 7 == 0)
        .count() as i64;
    let sql = "SELECT count(*) AS c FROM t WHERE m = 0 AND n > 10 AND n < 4000";
    assert!(plan(&e, sql).contains("ProgressiveFilterExec"));
    assert_eq!(query(&e, sql), vec![json!({"c": rows})]);
}

#[test]
fn an_or_of_conjunctions_keeps_a_row_that_matches_any_branch() {
    let mut e = engine();
    let (a, av) = ints(
        "a",
        true,
        vec![Some(1), Some(2), Some(3), None, Some(1), Some(9)],
    );
    let (b, bv) = ints(
        "b",
        true,
        vec![Some(5), Some(-1), Some(0), Some(4), None, Some(1)],
    );
    let schema = Arc::new(Schema::new(vec![a, b]));
    table(
        &mut e,
        "t",
        RecordBatch::try_new(schema, vec![av, bv]).unwrap(),
    );
    let sql = "SELECT a, b FROM t WHERE (a = 1 AND b > 0) OR (a = 2 AND b < 0) OR (a = 3 AND b = 0) ORDER BY a";
    assert!(
        plan(&e, sql).contains("ProgressiveFilterExec"),
        "{}",
        plan(&e, sql)
    );
    assert_eq!(
        query(&e, sql),
        vec![
            json!({"a": 1, "b": 5}),
            json!({"a": 2, "b": -1}),
            json!({"a": 3, "b": 0}),
        ]
    );
}

#[test]
fn a_cast_that_can_fail_stays_in_filter_exec_and_still_fails() {
    let mut e = engine();
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    let bad = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(0)])),
            Arc::new(StringArray::from(vec![Some("nope"), Some("4")])),
        ],
    )
    .unwrap();
    table(&mut e, "bad", bad);
    let sql = "SELECT count(*) AS c FROM bad WHERE a > 0 AND CAST(s AS INTEGER) > 0";
    let explained = plan(&e, sql);
    assert!(
        !explained.contains("ProgressiveFilterExec"),
        "a fallible cast is not reordered\n{explained}"
    );
    assert!(explained.contains("FilterExec"), "{explained}");
    assert!(
        e.sql(sql).is_err(),
        "a kept row whose cast fails still fails"
    );

    // The cast is the first conjunct: it is reached, and it fails, as it did before.
    let first = "SELECT count(*) AS c FROM bad WHERE CAST(s AS INTEGER) > 0 AND a > 0";
    assert!(
        e.sql(first).is_err(),
        "the original order still evaluates the cast"
    );

    // No nulls and the leading comparison is false on every row, so the cast is not evaluated.
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let skipped = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![0, 0, -1])),
            Arc::new(StringArray::from(vec!["nope", "nope", "nope"])),
        ],
    )
    .unwrap();
    table(&mut e, "skip", skipped);
    assert_eq!(
        query(
            &e,
            "SELECT count(*) AS c FROM skip WHERE a > 0 AND CAST(s AS INTEGER) > 0"
        ),
        vec![json!({"c": 0})]
    );

    // Nulls and a valid cast: a null comparison is not true, and the rows that are true are kept.
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("s", DataType::Utf8, false),
    ]));
    let valid = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None, Some(2), Some(0)])),
            Arc::new(StringArray::from(vec!["3", "9", "4", "1"])),
        ],
    )
    .unwrap();
    table(&mut e, "ok", valid);
    assert_eq!(
        query(
            &e,
            "SELECT count(*) AS c FROM ok WHERE a > 0 AND CAST(s AS INTEGER) > 0"
        ),
        vec![json!({"c": 2})]
    );
}

#[test]
fn a_date_range_and_a_between_are_evaluated_progressively() {
    let mut e = engine();
    let schema = Arc::new(Schema::new(vec![
        Field::new("ship", DataType::Date32, false),
        Field::new("disc", DataType::Int64, false),
        Field::new("qty", DataType::Int64, false),
    ]));
    // Day 0 is 1970-01-01. 1994-01-01 is day 8766, 1995-01-01 is day 9131.
    let ship: Vec<i32> = (0..3_000).map(|i| 8700 + (i % 500)).collect();
    let disc: Vec<i64> = (0..3_000).map(|i| (i % 11) as i64).collect();
    let qty: Vec<i64> = (0..3_000).map(|i| (i % 50) as i64).collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(arrow::array::Date32Array::from(ship.clone())),
            Arc::new(Int64Array::from(disc.clone())),
            Arc::new(Int64Array::from(qty.clone())),
        ],
    )
    .unwrap();
    table(&mut e, "line", batch);
    // 1994-01-01 is day 8766 from 1970-01-01, 1995-01-01 is day 9131. `+ INTERVAL` is Q6's form.
    let sql = "SELECT count(*) AS c FROM line \
               WHERE ship >= DATE '1994-01-01' \
               AND ship < DATE '1994-01-01' + INTERVAL '1' YEAR \
               AND disc BETWEEN 5 AND 7 \
               AND qty < 24";
    let explained = plan(&e, sql);
    assert!(
        explained.contains("ProgressiveFilterExec"),
        "Q6's shape is a progressive filter\n{explained}"
    );
    let (start, end) = (8766, 9131);
    let n = (0..3_000)
        .filter(|&i| ship[i] >= start && ship[i] < end && (5..=7).contains(&disc[i]) && qty[i] < 24)
        .count() as i64;
    assert_eq!(query(&e, sql), vec![json!({"c": n})]);
}

#[test]
fn division_stays_in_the_original_filter_and_keeps_the_same_rows() {
    let mut e = engine();
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("d", DataType::Int64, false),
    ]));
    let n: Vec<i64> = (0..500).map(|i| i % 20).collect();
    let d: Vec<i64> = (0..500).map(|i| i % 5).collect();
    table(
        &mut e,
        "t",
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(n.clone())),
                Arc::new(Int64Array::from(d.clone())),
            ],
        )
        .unwrap(),
    );
    let sql = "SELECT count(*) AS c FROM t WHERE n > 0 AND d <> 0 AND n / d > 1";
    let explained = plan(&e, sql);
    assert!(
        !explained.contains("ProgressiveFilterExec"),
        "division can fail, so the conjuncts stay in FilterExec\n{explained}"
    );
    let rows = n
        .iter()
        .zip(&d)
        .filter(|(n, d)| **n > 0 && **d != 0 && **n as f64 / **d as f64 > 1.0)
        .count() as i64;
    assert_eq!(query(&e, sql), vec![json!({"c": rows})]);
}

#[test]
fn a_decimal_between_like_tpch_q6_is_progressive() {
    let mut e = engine();
    let schema = Arc::new(Schema::new(vec![
        Field::new("disc", DataType::Decimal128(12, 2), false),
        Field::new("qty", DataType::Int64, false),
    ]));
    // Scale 2: 5 is 0.05, 6 is 0.06, 7 is 0.07. A third comparison keeps the predicate from
    // folding into the two-bound range that stays in `FilterExec`.
    let values: Vec<i128> = (0..200).map(|i| (i % 11) as i128).collect();
    let qty: Vec<i64> = (0..200).map(|i| (i % 50) as i64).collect();
    let disc = arrow::array::Decimal128Array::from(values.clone())
        .with_precision_and_scale(12, 2)
        .unwrap();
    table(
        &mut e,
        "line",
        RecordBatch::try_new(
            schema,
            vec![Arc::new(disc), Arc::new(Int64Array::from(qty.clone()))],
        )
        .unwrap(),
    );
    let sql = "SELECT count(*) AS c FROM line \
               WHERE disc >= 0.06 - 0.01 AND disc <= 0.06 + 0.01 AND qty < 24";
    let explained = plan(&e, sql);
    assert!(
        explained.contains("ProgressiveFilterExec"),
        "decimal bounds fold, and the comparisons are safe\n{explained}"
    );
    let n = values
        .iter()
        .zip(&qty)
        .filter(|(d, q)| (5..=7).contains(*d) && **q < 24)
        .count() as i64;
    assert_eq!(query(&e, sql), vec![json!({"c": n})]);
}

/// A conjunction whose first conjunct keeps few rows shrinks the batch, and the rows it returns
/// come from the shrunk batch, not a second filter over the input.
#[test]
fn a_shrunk_batch_is_the_output_and_the_answer_is_unchanged() {
    let mut e = engine();
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("c", DataType::Int64, false),
        Field::new("d", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let n = 6_000_i64;
    let col = |f: &dyn Fn(i64) -> i64| -> Arc<Int64Array> {
        Arc::new(Int64Array::from((0..n).map(f).collect::<Vec<_>>()))
    };
    table(
        &mut e,
        "t",
        RecordBatch::try_new(
            schema,
            vec![
                col(&|i| i % 100),
                col(&|i| i % 7),
                col(&|i| i % 3),
                col(&|i| i % 11),
                col(&|i| i),
            ],
        )
        .unwrap(),
    );
    let sql = "SELECT sum(v) AS s, count(*) AS c FROM t \
               WHERE a < 5 AND b >= 0 AND c < 2 AND d <> 4";
    let want: (i64, i64) = (0..n)
        .filter(|i| i % 100 < 5 && i % 3 < 2 && i % 11 != 4)
        .fold((0, 0), |(s, c), i| (s + i, c + 1));
    assert!(plan(&e, sql).contains("ProgressiveFilterExec"));
    assert_eq!(
        query(&e, sql),
        vec![json!({"s": want.0.to_string(), "c": want.1})]
    );
    let analyzed = query(&e, &format!("EXPLAIN ANALYZE {sql}"))
        .into_iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    let line = analyzed
        .split("\\n")
        .find(|l| l.contains("ProgressiveFilterExec"))
        .unwrap_or_else(|| panic!("no ProgressiveFilterExec in\n{analyzed}"));
    let shrunk: u64 = line
        .split("shrunk_batches=")
        .nth(1)
        .and_then(|rest| {
            rest.chars()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
                .parse()
                .ok()
        })
        .unwrap_or_else(|| panic!("no shrunk_batches in\n{line}"));
    assert!(shrunk > 0, "the batch was shrunk and read back\n{line}");
}

/// `df/compare.rs` answers the integer and date conjuncts itself (#668). Past one 64-bit word of
/// rows, with nulls, the count is the one worked out here.
#[test]
fn integer_and_date_conjuncts_over_many_words_match_each_row() {
    let mut e = engine();
    let small: Vec<Option<i32>> = (0..10_000)
        .map(|i| (i % 11 != 0).then_some(i % 97))
        .collect();
    let big: Vec<i64> = (0..10_000).map(|i| i % 89).collect();
    let day: Vec<i32> = (0..10_000).map(|i| 9_000 + i % 83).collect();
    let want = (0..10_000)
        .filter(|&i| small[i].is_some_and(|s| s < 50) && big[i] >= 10 && day[i] != 9_005)
        .count();
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Int32, true),
        Field::new("b", DataType::Int64, false),
        Field::new("d", DataType::Date32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(small)),
            Arc::new(Int64Array::from(big)),
            Arc::new(Date32Array::from(day)),
        ],
    )
    .unwrap();
    table(&mut e, "t", batch);
    // 9005 days after 1970-01-01.
    let sql = "SELECT count(*) AS n FROM t WHERE s < 50 AND 10 <= b AND d <> DATE '1994-08-28'";
    assert!(plan(&e, sql).contains("ProgressiveFilterExec"), "{sql}");
    assert_eq!(query(&e, sql), vec![json!({"n": want})]);
}
