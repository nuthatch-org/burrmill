//! Several `SUM(x + k)` over one integer are computed from one `SUM(x)` and one `COUNT(x)`
//! (`df/shiftedsums.rs`), as ClickBench Q30's ninety are, and are refused where a row's `x + k`
//! overflows, as each is alone.

use std::sync::Arc;

use arrow::array::{Int16Array, Int32Array, Int64Array, UInt8Array, UInt32Array};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use burrmill::Engine;

const ROWS: i64 = 6_000;

/// Row `i` of `t`: a key; `s`, a SMALLINT with NULLs in it, all of them where the key is 6; an
/// INTEGER near both ends of its type; `b`, a small BIGINT, and `top`, one that reaches the end; two
/// unsigned columns that reach theirs; and `v`, `s` with room to add to and to double.
fn g(i: i64) -> i64 {
    i % 7
}
fn s(i: i64) -> Option<i16> {
    match i % 5 {
        _ if g(i) == 6 => None,
        0 => None,
        1 => Some(i16::MAX),
        2 => Some(i16::MIN),
        _ => Some((i % 1_000) as i16),
    }
}
fn v(i: i64) -> Option<i16> {
    s(i).map(|s| s.clamp(-10_000, 10_000))
}
fn n(i: i64) -> i32 {
    match i % 3 {
        0 => i32::MAX - 9,
        1 => i32::MIN + 9,
        _ => i as i32,
    }
}

fn engine(dir: &std::path::Path) -> Engine {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 4,
        spill: None,
    })
    .unwrap();
    let rows = || 0..ROWS;
    let t = RecordBatch::try_from_iter(vec![
        (
            "g",
            Arc::new(Int64Array::from_iter_values(rows().map(g))) as _,
        ),
        ("s", Arc::new(Int16Array::from_iter(rows().map(s))) as _),
        ("v", Arc::new(Int16Array::from_iter(rows().map(v))) as _),
        (
            "n",
            Arc::new(Int32Array::from_iter_values(rows().map(n))) as _,
        ),
        ("b", Arc::new(Int64Array::from_iter_values(rows())) as _),
        (
            "top",
            Arc::new(Int64Array::from_iter_values(rows().map(|i| i64::MAX - i))) as _,
        ),
        (
            "u1",
            Arc::new(UInt8Array::from_iter_values(rows().map(|i| i as u8))) as _,
        ),
        (
            "u4",
            Arc::new(UInt32Array::from_iter_values(
                rows().map(|i| u32::MAX - i as u32),
            )) as _,
        ),
    ])
    .unwrap();
    // Two files, so that the partial and the final aggregate both run.
    let half = ROWS as usize / 2;
    let files = [t.slice(0, half), t.slice(half, half)]
        .iter()
        .enumerate()
        .map(|(i, b)| {
            let path = dir.join(format!("t-{i:064x}.parquet"));
            let f = std::fs::File::create(&path).unwrap();
            let mut w = parquet::arrow::ArrowWriter::try_new(f, b.schema(), None).unwrap();
            w.write(b).unwrap();
            w.close().unwrap();
            let len = std::fs::metadata(&path).unwrap().len();
            (path, len)
        })
        .collect();
    e.register_facts("t", &[], files, &[], (None, None))
        .unwrap();
    e
}

/// The rows of `sql`'s answer, column by column.
fn columns(e: &Engine, sql: &str) -> Vec<Vec<String>> {
    let batches = e.sql(sql).unwrap_or_else(|err| panic!("{sql}\n{err}"));
    let mut out = vec![Vec::new(); batches[0].num_columns()];
    for b in &batches {
        for (c, out) in b.columns().iter().zip(&mut out) {
            out.push(format!("{}", c.data_type()));
            out.extend((0..b.num_rows()).map(|i| array_value_to_string(c, i).unwrap()));
        }
    }
    out
}

/// How many columns of a shared sum the plan of `sql` computes.
fn shared(e: &Engine, sql: &str) -> usize {
    let plan = columns(e, &format!("EXPLAIN {sql}")).concat().concat();
    (0..9)
        .take_while(|i| plan.contains(&format!("__burrmill_shifted_sum_{i}")))
        .count()
}

/// `sums` over `from`, computed from `bases` shared sums, against each of them asked alone, where
/// there is nothing to share.
fn check(e: &Engine, bases: usize, sums: &[&str], from: &str) {
    let sql = format!("SELECT {} FROM {from}", sums.join(", "));
    assert_eq!(
        shared(e, &sql),
        bases,
        "{sql}\n{:?}",
        columns(e, &format!("EXPLAIN {sql}"))
    );
    for (sum, got) in sums.iter().zip(columns(e, &sql)) {
        let alone = format!("SELECT {sum} FROM {from}");
        assert_eq!(shared(e, &alone), 0, "{alone}");
        assert_eq!(vec![got], columns(e, &alone), "{sum} of {sql}");
    }
}

#[test]
fn sums_of_a_shifted_integer_share_one_sum() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let sums = [
        "sum(v)",
        "sum(v + 1)",
        "sum(2 + v)",
        "sum(v - 3)",
        "sum(v + -4)",
    ];
    check(&e, 1, &sums, "t");
    // `v` is NULL in every row of the last group, whose sums are NULL.
    check(&e, 1, &sums, "t GROUP BY g ORDER BY g");
    check(&e, 1, &sums, "t WHERE g = 6");
    check(&e, 1, &sums, "t WHERE g = 99");
    check(&e, 1, &sums, "t GROUP BY ROLLUP (g) ORDER BY g NULLS LAST");
    check(&e, 1, &["sum(n + 1)", "sum(n - 9000000000)"], "t");
    check(
        &e,
        1,
        &["sum(u4 + 1)", "sum(u4 - 1)", "sum(u4)"],
        "t WHERE b > 0",
    );
    check(&e, 1, &["sum(u1 + 1)", "sum(u1 + 2)"], "t WHERE u1 < 254");

    // The numbers themselves, not only that both ways agree.
    let present: Vec<i64> = (0..ROWS).filter_map(v_of).collect();
    let (sum, count) = (present.iter().sum::<i64>(), present.len() as i64);
    let got = columns(&e, "SELECT sum(v + 1), sum(v - 3) FROM t");
    assert_eq!(got[0][1], (sum + count).to_string());
    assert_eq!(got[1][1], (sum - 3 * count).to_string());
}

fn v_of(i: i64) -> Option<i64> {
    v(i).map(i64::from)
}

#[test]
fn only_like_sums_share() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    // A base for each column and each FILTER, among aggregates that are left where they were.
    let sums = [
        "min(v)",
        "sum(v + 1)",
        "sum(n + 1)",
        "count(*)",
        "sum(v + 2)",
        "avg(v + 2)",
        "sum(n + 2)",
        "sum(v + 1) FILTER (WHERE b > 10)",
        "sum(v + 2) FILTER (WHERE b > 10)",
        "sum(v + 3) FILTER (WHERE b > 20)",
        "sum(v * 2)",
        "max(b)",
    ];
    check(&e, 3, &sums, "t");
    check(&e, 3, &sums, "t GROUP BY g ORDER BY g");
    // One sum is not shared, however often it is written.
    check(&e, 0, &["sum(v + 1)", "sum(v + 1) * 2"], "t");
    // An expression of the sums, and a HAVING and an ORDER BY over them.
    let sql = "SELECT g, sum(v + 1) - sum(v) AS d FROM t GROUP BY g HAVING sum(v + 2) > sum(v) \
               ORDER BY sum(v + 3) - sum(v) DESC, g";
    assert_eq!(shared(&e, sql), 1);
    let mut want: Vec<(i64, i64)> = (0..6)
        .map(|k| {
            let rows = (0..ROWS).filter(|i| g(*i) == k && s(*i).is_some());
            (-(rows.count() as i64), k)
        })
        .collect();
    want.sort();
    let got = columns(&e, sql);
    let text =
        |f: fn(&(i64, i64)) -> i64| want.iter().map(|w| f(w).to_string()).collect::<Vec<_>>();
    assert_eq!(got[0][1..], text(|w| w.1));
    assert_eq!(got[1][1..], text(|w| -w.0));
}

/// An addition that overflows is refused though the sum is taken apart, and only then.
#[test]
fn a_shared_sum_refuses_where_an_addition_overflows() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let refused = |sums: &str, from: &str| {
        let sql = format!("SELECT {sums} FROM {from}");
        assert_eq!(shared(&e, &sql), 1, "{sql}");
        let err = e.sql(&sql).expect_err(&sql).to_string();
        assert!(err.to_lowercase().contains("overflow"), "{sql}\n{err}");
        // As each is refused alone, or one of them is.
        let alone = |s: &str| e.sql(&format!("SELECT {s} FROM {from}")).is_err();
        assert!(sums.split(", ").any(alone), "{sql}");
    };
    // `top` reaches the end of BIGINT and `s` both ends of SMALLINT, whose sums have room.
    refused("sum(top), sum(top + 1)", "t");
    refused("sum(top + 1), sum(top - 1)", "t WHERE b < 1");
    refused("sum(s), sum(s + 1)", "t");
    refused("sum(s), sum(s - 1)", "t");
    refused("sum(s), sum(1 + s)", "t GROUP BY g");
    refused("sum(u1), sum(u1 - 1)", "t");
    refused("sum(u1), sum(u1 + 1)", "t");
    let far = format!("sum(n + {}), sum(n)", i64::MAX - 5);
    refused(&far, "t");

    // One short of overflow, at each end.
    check(
        &e,
        1,
        &["sum(top)", "sum(top + 1)", "sum(top + 2)"],
        "t WHERE b > 1",
    );
    check(&e, 1, &["sum(s)", "sum(s + 1)"], "t WHERE s < 32767");
    check(&e, 1, &["sum(s)", "sum(s - 1)"], "t WHERE s > -32768");
    // The rows a FILTER leaves out are not added to.
    let kept = [
        "sum(s) FILTER (WHERE s < 32767)",
        "sum(s + 1) FILTER (WHERE s < 32767)",
    ];
    check(&e, 1, &kept, "t");
    // No row to overflow.
    check(&e, 1, &["sum(s)", "sum(s + 1)"], "t WHERE s IS NULL");
    check(&e, 1, &["sum(top)", "sum(top + 1)"], "t WHERE b < 0");
}
