//! TPC-H Q10's shape: an aggregate by wide dimension columns over a join to facts grouped on the
//! dimension key first (`df/groupdim.rs`).

use std::sync::{Arc, Mutex};

/// `BURRMILL_DISABLE_GROUP_DIM` is process-wide; CI runs this test binary with many threads.
static GROUP_DIM_LOCK: Mutex<()> = Mutex::new(());

use arrow::array::{ArrayRef, Decimal128Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;

fn write(e: &mut Engine, dir: &std::path::Path, table: &str, batch: RecordBatch) -> u64 {
    let path = dir.join(format!("{table}-{:064x}.parquet", 0));
    let mut w = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    e.register_facts(table, &[], vec![(path, len)], &[], (None, None))
        .unwrap();
    len
}

fn decimals(v: impl Iterator<Item = i128>) -> ArrayRef {
    Arc::new(
        Decimal128Array::from_iter_values(v)
            .with_precision_and_scale(15, 2)
            .unwrap(),
    )
}

#[derive(Clone, Copy)]
enum Edge {
    DuplicateNation,
    NullJoinKeys,
    FilteredCustomer,
}

fn q10_engine(dir: &std::path::Path, edge: Option<Edge>) -> Engine {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 4,
        spill: None,
    })
    .unwrap();
    let mut seed = 0xcafe_babe_u64;
    let mut next = |m: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % m) as i64
    };
    let custs = 500i64;
    let names: Vec<String> = (0..custs).map(|i| format!("Customer#{i:06}")).collect();
    let mut orders = Vec::new();
    let mut lines = Vec::new();
    for c in 0..custs {
        for o in 0..3 {
            let ok = c * 10 + o;
            if next(100) < 70 {
                orders.push((ok, c, next(90)));
            }
            for _ in 0..50 {
                for _ in 0..=next(4) {
                    let price = 1000 + next(5000);
                    let disc = next(30);
                    lines.push((ok, price, disc));
                }
            }
        }
    }
    if matches!(edge, Some(Edge::NullJoinKeys)) {
        orders.push((999_999, -1, 50));
        lines.push((999_999, 1234, 0));
    }
    let mut c_k_vals: Vec<Option<i64>> = (0..custs).map(Some).collect();
    let mut c_name_vals: Vec<String> = names.clone();
    let mut c_nat_vals: Vec<i64> = (0..custs).map(|i| i % 25).collect();
    let mut c_note_vals: Vec<String> = names.iter().map(|s| format!("{s}-addr")).collect();
    if matches!(edge, Some(Edge::NullJoinKeys)) {
        c_k_vals.push(None);
        c_name_vals.push("null_cust".into());
        c_nat_vals.push(0);
        c_note_vals.push("null-note".into());
    }
    let cust_nullable = matches!(edge, Some(Edge::NullJoinKeys));
    let cust_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("c_k", DataType::Int64, cust_nullable),
            Field::new("c_name", DataType::Utf8, false),
            Field::new("c_nat", DataType::Int64, false),
            Field::new("c_note", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(c_k_vals)) as ArrayRef,
            Arc::new(StringArray::from_iter_values(c_name_vals.iter())) as ArrayRef,
            Arc::new(Int64Array::from_iter_values(c_nat_vals)) as ArrayRef,
            Arc::new(StringArray::from_iter_values(c_note_vals.iter())) as ArrayRef,
        ],
    )
    .unwrap();
    let cust_bytes = write(&mut e, dir, "cust", cust_batch);
    let o_k_vals: Vec<i64> = orders.iter().map(|o| o.0).collect();
    let mut o_cust_vals: Vec<Option<i64>> = orders.iter().map(|o| Some(o.1)).collect();
    let o_day_vals: Vec<i64> = orders.iter().map(|o| o.2).collect();
    if matches!(edge, Some(Edge::NullJoinKeys)) {
        o_cust_vals.last_mut().unwrap().take();
    }
    let ord_nullable = matches!(edge, Some(Edge::NullJoinKeys));
    let ord_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("o_k", DataType::Int64, false),
            Field::new("o_cust", DataType::Int64, ord_nullable),
            Field::new("o_day", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(o_k_vals)) as ArrayRef,
            Arc::new(Int64Array::from(o_cust_vals)) as ArrayRef,
            Arc::new(Int64Array::from_iter_values(o_day_vals)) as ArrayRef,
        ],
    )
    .unwrap();
    let ord_bytes = write(&mut e, dir, "ords", ord_batch);
    let line_bytes = write(
        &mut e,
        dir,
        "lines",
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("l_ord", DataType::Int64, false),
                Field::new("l_price", DataType::Decimal128(15, 2), false),
                Field::new("l_disc", DataType::Decimal128(15, 2), false),
                Field::new("l_flag", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(lines.iter().map(|l| l.0))),
                decimals(lines.iter().map(|l| l.1 as i128 * 100)),
                decimals(lines.iter().map(|l| l.2 as i128)),
                Arc::new(StringArray::from_iter_values(lines.iter().map(|_| "R"))),
            ],
        )
        .unwrap(),
    );
    let nat_batch = if matches!(edge, Some(Edge::DuplicateNation)) {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n_k", DataType::Int64, false),
                Field::new("n_name", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values((0..25).chain([0]))),
                Arc::new(StringArray::from_iter_values(
                    (0..25)
                        .map(|i| format!("Nation{i}"))
                        .chain(["Nation0_dup".to_string()]),
                )),
            ],
        )
        .unwrap()
    } else {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n_k", DataType::Int64, false),
                Field::new("n_name", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(0..25)),
                Arc::new(StringArray::from_iter_values(
                    (0..25).map(|i| format!("Nation{i}")),
                )),
            ],
        )
        .unwrap()
    };
    let _ = write(&mut e, dir, "nat", nat_batch);
    assert!(line_bytes > ord_bytes + cust_bytes);
    assert!(line_bytes > ord_bytes + cust_bytes);
    e.set_small_statement_bytes(0);
    e
}

fn engine(dir: &std::path::Path) -> Engine {
    q10_engine(dir, None)
}

fn answer(e: &Engine, sql: &str) -> Vec<String> {
    e.sql(sql)
        .unwrap_or_else(|err| panic!("{sql}\n{err}"))
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .map(|r| r.to_string())
        .collect()
}

fn baseline(sql: &str, setup: impl FnOnce(&std::path::Path) -> Engine) -> Vec<String> {
    let tmp = tempfile::tempdir().unwrap();
    // SAFETY: serialized through `GROUP_DIM_LOCK` so no other test reads the var.
    unsafe { std::env::set_var("BURRMILL_DISABLE_GROUP_DIM", "1") };
    let out = answer(&setup(tmp.path()), sql);
    unsafe { std::env::remove_var("BURRMILL_DISABLE_GROUP_DIM") };
    out
}

fn plan(e: &Engine, sql: &str) -> String {
    let mut plan = String::new();
    for b in e.sql(&format!("EXPLAIN {sql}")).unwrap() {
        for row in burrmill::df::encode::rows(&b).unwrap() {
            plan.push_str(&row.to_string());
        }
    }
    plan
}

const Q10: &str = "SELECT c_name, c_k, n_name, CAST(sum(l_price) AS BIGINT) AS rev \
                 FROM cust, ords, lines, nat \
                 WHERE c_k = o_cust AND l_ord = o_k AND c_nat = n_k AND o_day >= 20 AND o_day < 80 AND l_flag = 'R' \
                 GROUP BY c_k, c_name, c_nat, n_name, c_note ORDER BY rev DESC";

fn assert_same_sql_with(sql: &str, build: &dyn Fn(&std::path::Path) -> Engine) {
    assert_same_sql_with_cmp(sql, build, |a, b| a == b);
}

fn assert_same_multiset(sql: &str, build: &dyn Fn(&std::path::Path) -> Engine) {
    assert_same_sql_with_cmp(sql, build, |a, b| {
        let mut x = a.to_vec();
        let mut y = b.to_vec();
        x.sort();
        y.sort();
        x == y
    });
}

fn assert_same_sql_with_cmp(
    sql: &str,
    build: &dyn Fn(&std::path::Path) -> Engine,
    same: impl Fn(&[String], &[String]) -> bool,
) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let e = build(dir);
    let expected = baseline(sql, |d| build(d));
    let got = answer(&e, sql);
    assert_eq!(got.len(), expected.len(), "row count for {sql}");
    assert!(
        same(&got, &expected),
        "answers for {sql}\nleft: {got:?}\nright: {expected:?}"
    );
    let p = plan(&e, sql);
    if p.contains("__group_dim") {
        assert!(
            !p.contains("Cross Join"),
            "dimension join must stay equi, not cross: {p}"
        );
    }
}

fn assert_rewrite(sql: &str) {
    assert_rewrite_parity(sql, &engine);
}

fn assert_rewrite_parity(sql: &str, build: &dyn Fn(&std::path::Path) -> Engine) {
    assert_same_sql_with(sql, build);
    let tmp = tempfile::tempdir().unwrap();
    let p = plan(&build(tmp.path()), sql);
    assert!(
        p.contains("__group_dim"),
        "expected group_dim rewrite in plan: {p}"
    );
}

fn locked(test: impl FnOnce()) {
    let _guard = GROUP_DIM_LOCK.lock().unwrap();
    test();
}

#[test]
fn q10_shaped_sum_matches_baseline_and_rewrites() {
    locked(|| assert_rewrite(Q10));
}

#[test]
fn q10_shaped_min_matches_baseline() {
    locked(|| {
        let sql = "SELECT c_name, min(l_price) FROM cust, ords, lines, nat \
                   WHERE c_k = o_cust AND l_ord = o_k AND c_nat = n_k AND o_day >= 20 AND o_day < 80 AND l_flag = 'R' \
                   GROUP BY c_name, c_k, c_nat, n_name, c_note ORDER BY 1";
        assert_same_sql_with(sql, &engine);
    });
}

#[test]
fn q10_shaped_count_matches_baseline() {
    locked(|| {
        let sql = "SELECT c_name, count(l_price) FROM cust, ords, lines, nat \
                   WHERE c_k = o_cust AND l_ord = o_k AND c_nat = n_k AND o_day >= 20 AND o_day < 80 AND l_flag = 'R' \
                   GROUP BY c_name, c_k, c_nat, n_name, c_note ORDER BY 1";
        assert_same_sql_with(sql, &engine);
    });
}

#[test]
fn duplicate_nation_keys_on_q10_shape() {
    locked(|| {
        let sql = "SELECT c_name, c_k, n_name, CAST(sum(l_price) AS BIGINT) AS rev \
                   FROM cust, ords, lines, nat \
                   WHERE c_k = o_cust AND l_ord = o_k AND c_nat = n_k AND o_day >= 20 AND o_day < 80 AND l_flag = 'R' \
                   GROUP BY c_k, c_name, c_nat, n_name, c_note ORDER BY rev DESC";
        let build = &|dir: &std::path::Path| q10_engine(dir, Some(Edge::DuplicateNation));
        assert_same_multiset(sql, build);
        let p = plan(&build(tempfile::tempdir().unwrap().path()), sql);
        assert!(p.contains("__group_dim"), "expected rewrite: {p}");
        assert!(!p.contains("Cross Join"), "must not cross join: {p}");
    });
}

#[test]
fn null_customer_and_order_keys_on_q10_shape() {
    locked(|| {
        let sql = "SELECT c_name, c_k, n_name, CAST(sum(l_price) AS BIGINT) AS rev \
                   FROM cust, ords, lines, nat \
                   WHERE c_k = o_cust AND l_ord = o_k AND c_nat = n_k AND o_day >= 20 AND o_day < 80 AND l_flag = 'R' \
                   GROUP BY c_k, c_name, c_nat, n_name, c_note ORDER BY rev DESC, c_name";
        assert_rewrite_parity(sql, &|dir| q10_engine(dir, Some(Edge::NullJoinKeys)));
    });
}

#[test]
fn filtered_customer_on_q10_shape() {
    locked(|| {
        let sql = "SELECT c_name, c_k, n_name, CAST(sum(l_price) AS BIGINT) AS rev \
                   FROM cust, ords, lines, nat \
                   WHERE c_k = o_cust AND l_ord = o_k AND c_nat = n_k AND o_day >= 20 AND o_day < 80 AND l_flag = 'R' \
                   AND c_name <> 'Customer#000042' \
                   GROUP BY c_k, c_name, c_nat, n_name, c_note ORDER BY rev DESC, c_name, n_name";
        assert_rewrite_parity(sql, &|dir| q10_engine(dir, Some(Edge::FilteredCustomer)));
    });
}
