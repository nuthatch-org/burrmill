//! A Parquet string column that a filter only compares is read as a dictionary and the filter
//! answers once per dictionary entry (`df/dictionary.rs`); the values are decoded for the rows
//! that stay. Answers are those of a plain scan, nulls included.

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;

const ROWS: i64 = 30_000;
const MODES: [Option<&str>; 8] = [
    Some("MAIL"),
    Some("SHIP"),
    Some("AIR"),
    Some("RAIL"),
    None,
    Some("TRUCK"),
    Some("FOB"),
    Some("REG AIR"),
];

fn mode(n: i64) -> Option<&'static str> {
    MODES[(n * 7 % 8) as usize]
}

fn engine(dir: &std::path::Path) -> Engine {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 4,
        spill: None,
    })
    .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("mode", DataType::Utf8, true),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let n: Vec<i64> = (0..ROWS).collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(n.clone())),
            Arc::new(StringArray::from_iter(n.iter().map(|x| mode(*x)))),
            Arc::new(StringArray::from_iter_values(
                n.iter().map(|x| format!("tag {x}")),
            )),
        ],
    )
    .unwrap();
    let path = dir.join(format!("rows-{:064x}.parquet", 0));
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    e.register_facts("rows", &[], vec![(path, len)], &[], (None, None))
        .unwrap();
    e
}

fn answer(e: &Engine, sql: &str) -> Vec<String> {
    e.sql(sql)
        .unwrap_or_else(|err| panic!("{sql}\n{err}"))
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .map(|r| r.to_string())
        .collect()
}

fn plan(e: &Engine, sql: &str) -> String {
    answer(e, &format!("EXPLAIN {sql}")).join("\n")
}

fn count(f: impl Fn(i64) -> bool) -> String {
    format!("{{\"c\":{}}}", (0..ROWS).filter(|n| f(*n)).count())
}

#[test]
fn comparisons_on_a_dictionary_column_give_a_plain_scans_answers() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    let is = |n: i64, m: &[&str]| mode(n).is_some_and(|x| m.contains(&x));
    for (sql, expected) in [
        (
            "SELECT count(*) AS c FROM rows WHERE mode IN ('MAIL', 'SHIP') AND n % 3 = 0",
            count(|n| is(n, &["MAIL", "SHIP"]) && n % 3 == 0),
        ),
        (
            "SELECT count(*) AS c FROM rows WHERE mode = 'AIR'",
            count(|n| is(n, &["AIR"])),
        ),
        (
            // A null is neither equal nor unequal.
            "SELECT count(*) AS c FROM rows WHERE mode <> 'AIR'",
            count(|n| mode(n).is_some_and(|x| x != "AIR")),
        ),
        (
            "SELECT count(*) AS c FROM rows WHERE mode IS NULL AND n > 100",
            count(|n| mode(n).is_none() && n > 100),
        ),
        (
            "SELECT count(*) AS c FROM rows WHERE mode LIKE 'R%' AND n > 100",
            count(|n| mode(n).is_some_and(|x| x.starts_with('R')) && n > 100),
        ),
        (
            "SELECT count(*) AS c FROM rows WHERE mode NOT LIKE 'R%' AND n > 100",
            count(|n| mode(n).is_some_and(|x| !x.starts_with('R')) && n > 100),
        ),
        (
            // Two columns in one conjunct: the filter reads values.
            "SELECT count(*) AS c FROM rows WHERE (mode = 'MAIL' OR n = 5) AND n > 3",
            count(|n| (is(n, &["MAIL"]) || n == 5) && n > 3),
        ),
        (
            "SELECT count(*) AS c FROM rows WHERE mode = 'FOB' AND tag LIKE 'tag 1%'",
            count(|n| is(n, &["FOB"]) && format!("tag {n}").starts_with("tag 1")),
        ),
    ] {
        assert_eq!(answer(&e, sql), vec![expected], "{sql}");
    }
}

#[test]
fn the_column_is_given_back_as_values_to_what_reads_it() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    let sql = "SELECT mode, count(*) AS c, min(n) AS lo FROM rows \
               WHERE mode IN ('MAIL', 'SHIP') AND n % 5 = 0 GROUP BY mode ORDER BY mode";
    let mut expected = Vec::new();
    for m in ["MAIL", "SHIP"] {
        let rows: Vec<i64> = (0..ROWS)
            .filter(|n| mode(*n) == Some(m) && n % 5 == 0)
            .collect();
        expected.push(format!(
            "{{\"mode\":\"{m}\",\"c\":{},\"lo\":{}}}",
            rows.len(),
            rows[0]
        ));
    }
    assert_eq!(answer(&e, sql), expected);
    assert_eq!(
        answer(
            &e,
            "SELECT mode FROM rows WHERE mode = 'TRUCK' AND n < 20 ORDER BY n"
        ),
        (0..20)
            .filter(|n| mode(*n) == Some("TRUCK"))
            .map(|_| "{\"mode\":\"TRUCK\"}".to_string())
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_filter_that_only_compares_the_column_reads_it_as_a_dictionary() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    let compared = plan(
        &e,
        "SELECT n FROM rows WHERE mode IN ('MAIL', 'SHIP') AND n % 3 = 0 AND n > 5",
    );
    assert!(compared.contains("dictionary(mode@"), "{compared}");
    let read = plan(
        &e,
        "SELECT n FROM rows WHERE (mode = 'MAIL' OR n = 5) AND n % 3 = 0 AND n > 5",
    );
    assert!(!read.contains("dictionary("), "{read}");
}

#[test]
fn dictionary_filter_restores_decimal_payloads() {
    use arrow::array::Decimal128Array;

    let dir = tempfile::tempdir().unwrap();
    let mut e = engine(dir.path());
    let values = [Some(-999_999_999_999_999_i128), None, Some(123), Some(42)];
    let prices = Decimal128Array::from_iter(values)
        .with_precision_and_scale(15, 2)
        .unwrap();
    let batch = RecordBatch::try_from_iter(vec![
        (
            "flag",
            Arc::new(StringArray::from(vec!["R", "R", "N", "R"])) as arrow::array::ArrayRef,
        ),
        ("price", Arc::new(prices)),
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3, 4]))),
    ])
    .unwrap();
    let path = dir.path().join("prices.parquet");
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    e.register_facts("prices", &[], vec![(path, len)], &[], (None, None))
        .unwrap();
    let sql = "SELECT price FROM prices WHERE flag = 'R' ORDER BY id";
    let explain = plan(&e, sql);
    assert!(explain.contains("dictionary(flag@"), "{explain}");
    assert!(explain.contains("CAST(price@"), "{explain}");
    let batches = e.sql(sql).unwrap();
    let mut actual = Vec::new();
    for b in batches {
        assert_eq!(b.column(0).data_type(), &DataType::Decimal128(15, 2));
        actual.extend(
            b.column(0)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .iter(),
        );
    }
    assert_eq!(actual, [values[0], None, values[3]]);
}
