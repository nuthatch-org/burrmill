//! A string column read above a join only through predicates on its values is replaced by the
//! predicates' answers below the join (`df/joinedpredicates.rs`), and over a Parquet scan they
//! are answered once per dictionary entry (`df/dictionary.rs`). Answers are those of the plan
//! that carries the strings, nulls and rows an outer join pads included.

use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, StringArray};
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

/// Every third row's key, and ten keys that match no row.
fn keys() -> Vec<i64> {
    (0..ROWS).step_by(3).chain(ROWS..ROWS + 10).collect()
}

fn write(
    e: &mut Engine,
    dir: &std::path::Path,
    name: &str,
    fields: Vec<Field>,
    cols: Vec<ArrayRef>,
) {
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
    let path = dir.join(format!("{name}-{:064x}.parquet", 0));
    let mut w =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None)
            .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    e.register_facts(name, &[], vec![(path, len)], &[], (None, None))
        .unwrap();
}

fn engine(dir: &std::path::Path) -> Engine {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 4,
        spill: None,
    })
    .unwrap();
    let n: Vec<i64> = (0..ROWS).collect();
    write(
        &mut e,
        dir,
        "rows",
        vec![
            Field::new("n", DataType::Int64, false),
            Field::new("mode", DataType::Utf8, true),
        ],
        vec![
            Arc::new(Int64Array::from(n.clone())),
            Arc::new(StringArray::from_iter(n.iter().map(|x| mode(*x)))),
        ],
    );
    write(
        &mut e,
        dir,
        "keys",
        vec![Field::new("k", DataType::Int64, false)],
        vec![Arc::new(Int64Array::from(keys()))],
    );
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

/// `{"a":"..","c":..}`: how many matched rows `f` holds for, and how many matched.
fn counts(
    rows: impl Iterator<Item = Option<&'static str>> + Clone,
    f: impl Fn(Option<&str>) -> bool,
) -> String {
    format!(
        "{{\"a\":\"{}\",\"c\":{}}}",
        rows.clone().filter(|m| f(*m)).count(),
        rows.count()
    )
}

fn matched() -> impl Iterator<Item = Option<&'static str>> + Clone {
    keys().into_iter().filter(|k| *k < ROWS).map(mode)
}

#[test]
fn predicates_above_an_inner_join_give_the_strings_answers() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    for (sql, expected) in [
        (
            "SELECT sum(CASE WHEN mode LIKE 'R%' THEN 1 ELSE 0 END) AS a, count(*) AS c \
             FROM rows JOIN keys ON n = k",
            counts(matched(), |m| m.is_some_and(|x| x.starts_with('R'))),
        ),
        (
            "SELECT sum(CASE WHEN mode = 'MAIL' OR mode = 'SHIP' THEN 1 ELSE 0 END) AS a, \
             count(*) AS c FROM keys JOIN rows ON k = n",
            counts(matched(), |m| matches!(m, Some("MAIL" | "SHIP"))),
        ),
        (
            // A null is neither equal nor unequal, and `IS NULL` of it is true.
            "SELECT sum(CASE WHEN mode <> 'AIR' THEN 1 ELSE 0 END) AS a, count(*) AS c \
             FROM rows JOIN keys ON n = k",
            counts(matched(), |m| m.is_some_and(|x| x != "AIR")),
        ),
        (
            "SELECT sum(CASE WHEN mode IS NULL THEN 1 ELSE 0 END) AS a, count(*) AS c \
             FROM rows JOIN keys ON n = k",
            counts(matched(), |m| m.is_none()),
        ),
    ] {
        assert_eq!(answer(&e, &sql), vec![expected.clone()], "{sql}");
        let p = plan(&e, sql);
        assert!(p.contains("__joined_predicate"), "{sql}\n{p}");
        assert!(p.contains("dictionary(mode@"), "{sql}\n{p}");
    }
}

#[test]
fn two_predicates_on_one_column_are_two_answers() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    let sql = "SELECT sum(CASE WHEN mode IN ('AIR', 'REG AIR') THEN 1 ELSE 0 END) AS a, \
               sum(CASE WHEN mode NOT IN ('AIR', 'REG AIR') THEN 1 ELSE 0 END) AS b \
               FROM rows JOIN keys ON n = k";
    let air = matched()
        .filter(|m| matches!(m, Some("AIR" | "REG AIR")))
        .count();
    let other = matched()
        .filter(|m| m.is_some_and(|x| x != "AIR" && x != "REG AIR"))
        .count();
    assert_eq!(
        answer(&e, sql),
        vec![format!("{{\"a\":\"{air}\",\"b\":\"{other}\"}}")]
    );
    let p = plan(&e, sql);
    assert!(p.contains("__joined_predicate_rows_mode_1"), "{p}");
}

#[test]
fn a_padded_side_and_a_column_read_otherwise_keep_the_strings() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    // The ten keys that match no row have a null `mode`, which `IS NULL` holds for.
    let padded = "SELECT sum(CASE WHEN mode IS NULL THEN 1 ELSE 0 END) AS a, count(*) AS c \
                  FROM keys LEFT JOIN rows ON k = n";
    let all = keys()
        .into_iter()
        .map(|k| if k < ROWS { mode(k) } else { None });
    assert_eq!(answer(&e, padded), vec![counts(all, |m| m.is_none())]);
    assert!(!plan(&e, padded).contains("__joined_predicate"));

    // The preserved side of the same join is not padded.
    let preserved = "SELECT sum(CASE WHEN mode IS NULL THEN 1 ELSE 0 END) AS a, count(*) AS c \
                     FROM rows LEFT JOIN keys ON n = k";
    assert_eq!(
        answer(&e, preserved),
        vec![counts((0..ROWS).map(mode), |m| m.is_none())]
    );
    assert!(plan(&e, preserved).contains("__joined_predicate"));

    let read = "SELECT mode, sum(CASE WHEN mode = 'AIR' THEN 1 ELSE 0 END) AS a \
                FROM rows JOIN keys ON n = k WHERE n < 30 GROUP BY mode ORDER BY mode";
    assert!(!plan(&e, read).contains("__joined_predicate"));
    let mut expected: Vec<Option<&str>> = (0..30).step_by(3).map(mode).collect();
    expected.sort();
    expected.dedup();
    let expected: Vec<String> = expected
        .into_iter()
        .map(|m| match m {
            None => "{\"mode\":null,\"a\":\"0\"}".to_string(),
            Some(x) => format!(
                "{{\"mode\":\"{x}\",\"a\":\"{}\"}}",
                if x == "AIR" {
                    (0..30)
                        .step_by(3)
                        .filter(|n| mode(*n) == Some("AIR"))
                        .count()
                } else {
                    0
                }
            ),
        })
        .collect();
    let mut got = answer(&e, read);
    // `ORDER BY mode` puts the null last.
    got.sort();
    let mut expected = expected;
    expected.sort();
    assert_eq!(got, expected);
}
