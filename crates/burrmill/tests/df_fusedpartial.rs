//! A partial aggregate over a filter takes the filter as a selection instead of a filtered copy.
//!
//! The answers are those of the filter first: a group only dropped rows opened is absent, a row
//! the filter drops cannot make a checked product or sum refuse, one it keeps still does, and a
//! batch the filter empties adds nothing.

use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Decimal128Array, Int64Array, StringArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use burrmill::{BurrmillError, Engine};

const D38MAX: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;

struct Cols {
    g: Vec<i64>,
    flag: Vec<i64>,
    x: Vec<i64>,
    y: Vec<i64>,
    d: Vec<i128>,
}

fn batch(c: &Cols) -> RecordBatch {
    RecordBatch::try_from_iter(vec![
        ("g", Arc::new(Int64Array::from(c.g.clone())) as ArrayRef),
        ("flag", Arc::new(Int64Array::from(c.flag.clone()))),
        ("x", Arc::new(Int64Array::from(c.x.clone()))),
        ("y", Arc::new(Int64Array::from(c.y.clone()))),
        (
            "d",
            Arc::new(
                Decimal128Array::from(c.d.clone())
                    .with_precision_and_scale(38, 0)
                    .unwrap(),
            ),
        ),
    ])
    .unwrap()
}

/// Each batch is its own segment file, so the table has as many partitions.
fn engine(batches: &[Cols]) -> (tempfile::TempDir, Engine) {
    let tmp = tempfile::tempdir().unwrap();
    let segs = tmp.path().join("segments");
    std::fs::create_dir(&segs).unwrap();
    write(&segs, batches);
    let e = Engine::open_segments(&segs).unwrap();
    // A small table is otherwise planned as one partition and a single-step aggregate.
    e.set_small_statement_bytes(0);
    (tmp, e)
}

fn write(segs: &Path, batches: &[Cols]) {
    for (i, c) in batches.iter().enumerate() {
        let b = batch(c);
        let f = std::fs::File::create(segs.join(format!("t-{i:064x}.parquet"))).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, b.schema(), None).unwrap();
        w.write(&b).unwrap();
        w.close().unwrap();
    }
}

fn rows(e: &Engine, sql: &str) -> Vec<Vec<String>> {
    let batches = e.sql(sql).unwrap_or_else(|err| panic!("{sql}\n{err:?}"));
    let mut out = Vec::new();
    for b in &batches {
        let cols: Vec<ArrayRef> = b
            .columns()
            .iter()
            .map(|c| arrow::compute::cast(c, &DataType::Utf8).unwrap())
            .collect();
        for i in 0..b.num_rows() {
            out.push(
                cols.iter()
                    .map(|c| {
                        let s = c.as_any().downcast_ref::<StringArray>().unwrap();
                        if s.is_null(i) {
                            "NULL".into()
                        } else {
                            s.value(i).to_string()
                        }
                    })
                    .collect(),
            );
        }
    }
    out
}

fn fused(e: &Engine, sql: &str) -> bool {
    rows(e, &format!("EXPLAIN {sql}"))
        .iter()
        .flatten()
        .any(|s| s.contains("FusedPartialExec"))
}

fn plain(rows: usize, f: impl Fn(usize) -> (i64, i64, i64, i64, i128)) -> Cols {
    let mut c = Cols {
        g: vec![],
        flag: vec![],
        x: vec![],
        y: vec![],
        d: vec![],
    };
    for i in 0..rows {
        let (g, flag, x, y, d) = f(i);
        c.g.push(g);
        c.flag.push(flag);
        c.x.push(x);
        c.y.push(y);
        c.d.push(d);
    }
    c
}

const SUMS: &str = "SELECT g, sum(x * y), sum(d), avg(x), count(*) FROM t WHERE flag <= 5 \
                    GROUP BY g ORDER BY g";
const SUM_AND_AVG: &str = "SELECT g, sum(d), avg(d), sum(x), avg(x) FROM t WHERE flag <= 5 \
                             GROUP BY g ORDER BY g";

/// Group `g` of a row, whether it is kept and the values it adds, for a table of three
/// partitions: one mixed, one kept whole and one the filter empties.
fn tables() -> Vec<Cols> {
    let mixed = plain(30_000, |i| {
        let i = i as i64;
        // Group 9 is only ever on dropped rows.
        let g = if i % 7 == 0 { 9 } else { i % 3 };
        let flag = if g == 9 || i % 50 == 1 { 10 } else { 1 };
        (g, flag, i % 1000, 3, i128::from(i))
    });
    let whole = plain(10_000, |i| {
        let i = i as i64;
        (i % 3, 2, 5, i, 1)
    });
    let empty = plain(20_000, |i| (i as i64 % 3, 99, 1, 1, 1));
    vec![mixed, whole, empty]
}

#[test]
fn a_selection_answers_what_the_filter_first_answers() {
    let t = tables();
    let mut sums = [(0i128, 0i128, 0i128, 0u64); 3];
    for c in &t {
        for i in 0..c.g.len() {
            if c.flag[i] <= 5 {
                let s = &mut sums[c.g[i] as usize];
                s.0 += i128::from(c.x[i]) * i128::from(c.y[i]);
                s.1 += c.d[i];
                s.2 += i128::from(c.x[i]);
                s.3 += 1;
            }
        }
    }
    let (_tmp, e) = engine(&t);
    assert!(fused(&e, SUMS));
    let got = rows(&e, SUMS);
    assert_eq!(got.len(), 3, "group 9 only had dropped rows: {got:?}");
    for (g, s) in sums.iter().enumerate() {
        assert_eq!(got[g][0], g.to_string());
        assert_eq!(got[g][1], s.0.to_string());
        assert_eq!(got[g][2], s.1.to_string());
        assert_eq!(got[g][4], s.3.to_string());
        // avg(x) is a double: the exact quotient of the exact sum.
        let avg: f64 = got[g][3].parse().unwrap();
        assert!((avg - s.2 as f64 / s.3 as f64).abs() < 1e-9, "{got:?}");
    }
}

fn rows_with_sum_avg_sharing(sql: &str, disabled: bool) -> Vec<Vec<String>> {
    let t = tables();
    let (_tmp, e) = engine(&t);
    assert!(fused(&e, sql));
    if disabled {
        // SAFETY: single-threaded test; unset before return.
        unsafe {
            std::env::set_var("BURRMILL_DISABLE_SUM_AVG_SHARE", "1");
        }
    }
    let got = rows(&e, sql);
    if disabled {
        unsafe {
            std::env::remove_var("BURRMILL_DISABLE_SUM_AVG_SHARE");
        }
    }
    got
}

#[test]
fn sum_and_avg_sharing_matches_answers_with_sharing_disabled() {
    let shared = rows_with_sum_avg_sharing(SUM_AND_AVG, false);
    let baseline = rows_with_sum_avg_sharing(SUM_AND_AVG, true);
    assert_eq!(shared, baseline, "sharing on must match baseline");
    assert_eq!(shared.len(), 3);
    for row in &shared {
        assert_eq!(row.len(), 5);
    }
}

#[test]
fn sum_and_avg_on_the_same_column_share_one_accumulator_update() {
    let t = tables();
    let mut sums = [(0i128, 0i128, 0u64); 3];
    for c in &t {
        for i in 0..c.g.len() {
            if c.flag[i] <= 5 {
                let s = &mut sums[c.g[i] as usize];
                s.0 += c.d[i];
                s.1 += i128::from(c.x[i]);
                s.2 += 1;
            }
        }
    }
    let (_tmp, e) = engine(&t);
    assert!(fused(&e, SUM_AND_AVG));
    let got = rows(&e, SUM_AND_AVG);
    assert_eq!(got.len(), 3);
    for (g, s) in sums.iter().enumerate() {
        assert_eq!(got[g][0], g.to_string());
        assert_eq!(got[g][1], s.0.to_string());
        let avg_d: f64 = got[g][2].parse().unwrap();
        assert!((avg_d - s.0 as f64 / s.2 as f64).abs() < 1e-6, "{got:?}");
        assert_eq!(got[g][3], s.1.to_string());
        let avg_x: f64 = got[g][4].parse().unwrap();
        assert!((avg_x - s.1 as f64 / s.2 as f64).abs() < 1e-6, "{got:?}");
    }
}

#[test]
fn a_filter_that_empties_every_batch_answers_no_groups() {
    let (_tmp, e) = engine(&[
        plain(20_000, |i| (i as i64 % 3, 99, 1, 1, 1)),
        plain(100, |i| (i as i64, 99, 1, 1, 1)),
    ]);
    assert!(fused(&e, SUMS));
    assert!(rows(&e, SUMS).is_empty());
}

#[test]
fn a_dropped_row_cannot_make_a_product_refuse() {
    // i64::MAX * 2 overflows, on a row in the middle of a batch the filter keeps 99% of.
    let mut c = plain(10_000, |i| (i as i64 % 2, 1, 2, 3, 1));
    c.flag[5_000] = 10;
    c.x[5_000] = i64::MAX;
    c.y[5_000] = 2;
    let (_tmp, e) = engine(&[c]);
    assert!(fused(&e, SUMS));
    let got = rows(&e, SUMS);
    assert_eq!(got.len(), 2);
    assert_eq!(got[0][1], (4_999i64 * 6).to_string());
    assert_eq!(got[0][4], "4999");
    assert_eq!(got[1][1], (5_000i64 * 6).to_string());
}

#[test]
fn a_kept_row_still_makes_a_product_refuse() {
    let mut c = plain(10_000, |i| (i as i64 % 2, 1, 2, 3, 1));
    c.x[5_000] = i64::MAX;
    c.y[5_000] = 2;
    let (_tmp, e) = engine(&[c]);
    assert!(fused(&e, SUMS));
    match e.sql(SUMS) {
        Err(BurrmillError::Overflow(_)) => {}
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_kept_sum_still_refuses_past_decimal_38_and_a_dropped_one_does_not() {
    // Two kept values of the widest decimal: the sum leaves 38 digits.
    let kept = plain(10_000, |i| {
        let big = i == 10 || i == 20;
        // Row 5 is dropped, so that the filter is not one the footer settles.
        (
            i as i64 % 2,
            if i == 5 { 10 } else { 1 },
            1,
            1,
            if big { D38MAX } else { 0 },
        )
    });
    let (_tmp, e) = engine(&[kept]);
    assert!(fused(&e, SUMS));
    match e.sql(SUMS) {
        Err(BurrmillError::Overflow(m)) => {
            assert!(m.contains("199999999999999999999999999999999999998"), "{m}")
        }
        other => panic!("{other:?}"),
    }
    // The second one is dropped by the filter: the sum is the first alone.
    let dropped = plain(10_000, |i| {
        let big = i == 10 || i == 20;
        (
            i as i64 % 2,
            if i == 20 { 10 } else { 1 },
            1,
            1,
            if big { D38MAX } else { 0 },
        )
    });
    let (_tmp, e) = engine(&[dropped]);
    assert!(fused(&e, SUMS));
    let got = rows(&e, SUMS);
    assert_eq!(got[0][2], D38MAX.to_string());
}

#[test]
fn a_filter_that_keeps_few_rows_is_applied_first() {
    // 1% kept: each batch is filtered before anything is computed, and the answers are the same.
    let c = plain(20_000, |i| {
        let i = i as i64;
        (i % 3, if i % 100 == 0 { 1 } else { 10 }, 2, 3, 1)
    });
    let (_tmp, e) = engine(&[c]);
    assert!(fused(&e, SUMS));
    let got = rows(&e, SUMS);
    let total: i64 = got.iter().map(|r| r[4].parse::<i64>().unwrap()).sum();
    assert_eq!(total, 200);
}
