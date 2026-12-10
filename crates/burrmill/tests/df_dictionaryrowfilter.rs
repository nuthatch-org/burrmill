//! A conjunct on a dictionary-encoded string column that the Parquet reader evaluates as a row
//! filter is answered once per dictionary entry, not once per row on decoded strings (the
//! vendored `burrmill-parquet-source`, `row_filter.rs`). The answers are those of a plain scan,
//! nulls included, and a file whose column is not dictionary-encoded is filtered as before.

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;
use parquet::file::properties::WriterProperties;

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

fn write(
    path: &std::path::Path,
    schema: Arc<Schema>,
    batch: &RecordBatch,
    dictionary: bool,
) -> u64 {
    let props = WriterProperties::builder()
        .set_dictionary_enabled(dictionary)
        .build();
    let mut w = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(path).unwrap(),
        schema,
        Some(props),
    )
    .unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
    std::fs::metadata(path).unwrap().len()
}

/// `rows` has `n`, a nullable `mode` over eight values and `note`, text that is new on every row.
/// `keys` is one `n` in 101, small enough next to `rows` for the join's filter to stay in
/// the reader, which is what keeps the reader evaluating the `WHERE` as well. With `dictionary`
/// off the writer does not dictionary-encode `rows` at all.
fn engine(dir: &std::path::Path, dictionary: bool) -> Engine {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 4,
        spill: None,
    })
    .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("mode", DataType::Utf8, true),
        Field::new("note", DataType::Utf8, false),
    ]));
    let n: Vec<i64> = (0..ROWS).collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(n.clone())),
            Arc::new(StringArray::from_iter(n.iter().map(|x| mode(*x)))),
            Arc::new(StringArray::from_iter_values(
                n.iter().map(|x| format!("note {x}")),
            )),
        ],
    )
    .unwrap();
    let rows = dir.join(format!("rows-{:064x}.parquet", 0));
    let len = write(&rows, schema, &batch, dictionary);
    e.register_facts("rows", &[], vec![(rows, len)], &[], (None, None))
        .unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(
            (0..ROWS).step_by(101),
        ))],
    )
    .unwrap();
    let keys = dir.join(format!("keys-{:064x}.parquet", 0));
    let len = write(&keys, schema, &batch, true);
    e.register_facts("keys", &[], vec![(keys, len)], &[], (None, None))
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

/// The `rows` scan's line in `EXPLAIN ANALYZE`.
fn scan(e: &Engine, sql: &str) -> String {
    let plan = answer(e, &format!("EXPLAIN ANALYZE {sql}")).join("");
    plan.split("\\n")
        .find(|l| l.contains("DataSourceExec") && l.contains("rows-"))
        .unwrap_or_else(|| panic!("no rows scan in {plan}"))
        .to_string()
}

/// A counter of the scan's metrics, `None` when it has none by that name.
fn metric(scan: &str, name: &str) -> Option<u64> {
    let rest = scan.split(&format!("{name}=")).nth(1)?;
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().ok()
}

fn sum(f: impl Fn(i64) -> bool) -> String {
    let (c, l) = (0..ROWS)
        .filter(|n| n % 101 == 0 && f(*n))
        .fold((0, 0), |(c, l), n| (c + 1, l + format!("note {n}").len()));
    format!("{{\"c\":{c},\"l\":\"{l}\"}}")
}

const SELECT: &str = "SELECT count(*) AS c, sum(length(note)) AS l FROM rows JOIN keys ON n = k";

#[test]
fn conjuncts_on_a_dictionary_column_are_answered_per_entry_in_the_reader() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path(), true);
    let is = |n: i64, m: &[&str]| mode(n).is_some_and(|x| m.contains(&x));
    for (clause, expected) in [
        (
            "mode IN ('MAIL', 'SHIP', 'REG AIR')",
            sum(|n| is(n, &["MAIL", "SHIP", "REG AIR"])),
        ),
        ("mode = 'AIR'", sum(|n| is(n, &["AIR"]))),
        // A null is neither equal nor unequal.
        (
            "mode <> 'AIR'",
            sum(|n| mode(n).is_some_and(|x| x != "AIR")),
        ),
        ("mode IS NULL", sum(|n| mode(n).is_none())),
        (
            "mode LIKE '%AIR' AND mode <> 'AIR'",
            sum(|n| is(n, &["REG AIR"])),
        ),
        (
            "mode = 'MAIL' OR mode = 'FOB'",
            sum(|n| is(n, &["MAIL", "FOB"])),
        ),
    ] {
        let sql = format!("{SELECT} WHERE {clause}");
        assert_eq!(answer(&e, &sql), vec![expected], "{sql}");
        let line = scan(&e, &sql);
        assert!(
            metric(&line, "pushdown_dictionary_batches").is_some_and(|b| b > 0),
            "the reader did not answer {clause} per dictionary entry: {line}"
        );
    }
}

#[test]
fn a_conjunct_that_reads_another_column_too_is_answered_per_row() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path(), true);
    let sql = format!("{SELECT} WHERE mode = 'MAIL' OR length(note) = 7");
    let expected = sum(|n| mode(n) == Some("MAIL") || format!("note {n}").len() == 7);
    assert_eq!(answer(&e, &sql), vec![expected], "{sql}");
    let line = scan(&e, &sql);
    assert_eq!(
        metric(&line, "pushdown_dictionary_batches"),
        Some(0),
        "{line}"
    );
}

#[test]
fn a_column_the_writer_did_not_dictionary_encode_is_filtered_as_before() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path(), false);
    let sql = format!("{SELECT} WHERE mode IN ('MAIL', 'SHIP')");
    let expected = sum(|n| matches!(mode(n), Some("MAIL" | "SHIP")));
    assert_eq!(answer(&e, &sql), vec![expected], "{sql}");
    let line = scan(&e, &sql);
    assert!(
        metric(&line, "pushdown_rows_pruned").is_some_and(|p| p > 0),
        "the reader did not filter: {line}"
    );
    assert_eq!(
        metric(&line, "pushdown_dictionary_batches"),
        Some(0),
        "{line}"
    );
}
