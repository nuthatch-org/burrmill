//! Sums of one column plus constants, ClickBench Q30's shape, read the column's `sum` and `count`
//! once (`df/shiftedsums.rs`). Each answer is compared with one worked out here from the rows.

use std::sync::Arc;

use arrow::array::{Int16Array, Int32Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;

/// `x` a SMALLINT with NULLs and both extremes, `y` an INTEGER near its extremes, `z` a BIGINT.
fn rows() -> Vec<(Option<i16>, i32, i64)> {
    (0..5_000)
        .map(|i| {
            let x = match i {
                0 => Some(i16::MIN),
                1 => Some(i16::MAX),
                i if i % 7 == 0 => None,
                i => Some((i % 1999) as i16),
            };
            let y = if i % 2 == 0 {
                i32::MAX - 50_000
            } else {
                i32::MIN + 50_000 + i
            };
            (x, y, i64::from(i))
        })
        .collect()
}

fn engine(dir: &std::path::Path) -> Engine {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 4,
        spill: None,
    })
    .unwrap();
    let r = rows();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int16, true),
            Field::new("y", DataType::Int32, false),
            Field::new("z", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int16Array::from_iter(r.iter().map(|r| r.0))),
            Arc::new(Int32Array::from_iter_values(r.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(r.iter().map(|r| r.2))),
        ],
    )
    .unwrap();
    let path = dir.join(format!("t-{:064x}.parquet", 0));
    let mut w = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    e.register_facts("t", &[], vec![(path, len)], &[], (None, None))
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

/// `sum(column + c)` for each `c`, worked out by adding every row from `first` on.
fn expected(
    column: impl Fn(&(Option<i16>, i32, i64)) -> Option<i64>,
    first: usize,
    offsets: &[i64],
) -> Vec<i128> {
    offsets
        .iter()
        .map(|c| {
            rows()
                .iter()
                .skip(first)
                .filter_map(&column)
                .map(|v| i128::from(v) + i128::from(*c))
                .sum()
        })
        .collect()
}

/// The numbers in the answer's only row, in order.
fn numbers(row: &str) -> Vec<i128> {
    let row: serde_json::Value = serde_json::from_str(row).unwrap();
    row.as_object()
        .unwrap()
        .values()
        .map(|v| v.to_string().trim_matches('"').parse().unwrap())
        .collect()
}

#[test]
fn sums_of_a_shifted_column_share_one_sum_and_count() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    // 40000 does not fit SMALLINT, so `x + 40000` is made in BIGINT.
    let offsets = [0, 1, 89, -5, 40_000];
    for (name, column) in [
        (
            "x",
            (|r| r.0.map(i64::from)) as fn(&(Option<i16>, i32, i64)) -> Option<i64>,
        ),
        ("y", |r| Some(i64::from(r.1))),
    ] {
        let sql = format!(
            "SELECT sum({name}) AS a, sum({name} + 1) AS b, sum(89 + {name}) AS c, \
             sum({name} + -5) AS d, sum({name} + 40000) AS f FROM t WHERE z > 1"
        );
        let got = answer(&e, &sql);
        assert_eq!(got.len(), 1);
        let mut want = expected(column, 2, &offsets);
        let mut have = numbers(&got[0]);
        // The row's keys are a, b, c, d, f, in whichever order the map keeps.
        want.sort_unstable();
        have.sort_unstable();
        assert_eq!(have, want, "{sql}");
        let plan = plan(&e, &sql);
        // One column summed, in the logical plan's one aggregate and the physical plan's.
        assert_eq!(plan.matches("checked_sum(").count(), 2, "{plan}");
    }
}

#[test]
fn two_columns_and_another_aggregate_keep_their_places() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    let sql = "SELECT sum(x + 1) AS a, count(*) AS b, sum(y + 1) AS c, sum(x + 2) AS d, \
               sum(y + 2) AS f, sum(x + 3) AS g, sum(y + 3) AS h FROM t WHERE z > 1";
    let row: serde_json::Value = serde_json::from_str(&answer(&e, sql)[0]).unwrap();
    let got = |k: &str| {
        row[k]
            .to_string()
            .trim_matches('"')
            .parse::<i128>()
            .unwrap()
    };
    let x = expected(|r| r.0.map(i64::from), 2, &[1, 2, 3]);
    let y = expected(|r| Some(i64::from(r.1)), 2, &[1, 2, 3]);
    assert_eq!([got("a"), got("d"), got("g")].to_vec(), x);
    assert_eq!([got("c"), got("f"), got("h")].to_vec(), y);
    assert_eq!(got("b"), 4_998);
    let plan = plan(&e, sql);
    // `x` and `y` once each, in both plans.
    assert_eq!(plan.matches("checked_sum(").count(), 4, "{plan}");
}

#[test]
fn no_rows_sum_to_null() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    let got = answer(
        &e,
        "SELECT sum(x) AS a, sum(x + 1) AS b, sum(x + 2) AS c FROM t WHERE z < 0",
    );
    let row: serde_json::Value = serde_json::from_str(&got[0]).unwrap();
    assert!(
        row.as_object().unwrap().values().all(|v| v.is_null()),
        "{row}"
    );
}

#[test]
fn a_bigint_column_is_left_to_refuse_row_by_row() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    let sql = "SELECT sum(z) AS a, sum(z + 1) AS b, sum(z + 2) AS c FROM t";
    assert!(!plan(&e, sql).contains("__shifted"));
    // A row past BIGINT still refuses.
    let over = "SELECT sum(z), sum(z + 9223372036854775807), sum(z + 2) FROM t";
    assert!(e.sql(over).is_err());
}

/// The fixture's `x` holds both extremes, so a constant that fits SMALLINT refuses as the rows do,
/// and the same constant over the rows that stay in range answers.
#[test]
fn a_smallint_sum_refuses_where_a_row_would() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    for c in ["1", "-1"] {
        let sql = format!("SELECT sum(x) AS a, sum(x + {c}) AS b, sum(x + 0) AS c FROM t");
        assert!(plan(&e, &sql).contains("__shifted"), "{sql}");
        let Err(refused) = e.sql(&sql) else {
            panic!("a row overflows SMALLINT: {sql}");
        };
        assert!(refused.to_string().contains("overflow"), "{refused}");
        // Row 0 is the least SMALLINT and row 1 the greatest.
        let kept = format!("{sql} WHERE z > 1");
        let mut have = numbers(&answer(&e, &kept)[0]);
        let mut want = expected(|r| r.0.map(i64::from), 2, &[0, c.parse().unwrap(), 0]);
        have.sort_unstable();
        want.sort_unstable();
        assert_eq!(have, want, "{kept}");
    }
}
