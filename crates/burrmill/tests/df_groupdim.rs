//! TPC-H Q10's shape: an aggregate by wide dimension columns over a join to facts grouped on the
//! dimension key first (`df/groupdim.rs`).

use std::sync::Arc;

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

fn engine(dir: &std::path::Path) -> Engine {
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
    let cust_bytes = write(
        &mut e,
        dir,
        "cust",
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("c_k", DataType::Int64, false),
                Field::new("c_name", DataType::Utf8, false),
                Field::new("c_nat", DataType::Int64, false),
                Field::new("c_note", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(0..custs)),
                Arc::new(StringArray::from_iter_values(names.iter())),
                Arc::new(Int64Array::from_iter_values((0..custs).map(|i| i % 25))),
                Arc::new(StringArray::from_iter_values(
                    names.iter().map(|s| format!("{s}-addr")),
                )),
            ],
        )
        .unwrap(),
    );
    let ord_bytes = write(
        &mut e,
        dir,
        "ords",
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("o_k", DataType::Int64, false),
                Field::new("o_cust", DataType::Int64, false),
                Field::new("o_day", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(orders.iter().map(|o| o.0))),
                Arc::new(Int64Array::from_iter_values(orders.iter().map(|o| o.1))),
                Arc::new(Int64Array::from_iter_values(orders.iter().map(|o| o.2))),
            ],
        )
        .unwrap(),
    );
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
    let _ = write(
        &mut e,
        dir,
        "nat",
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
        .unwrap(),
    );
    assert!(line_bytes > ord_bytes + cust_bytes);
    e.set_small_statement_bytes(0);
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

fn baseline(sql: &str, setup: impl FnOnce(&std::path::Path) -> Engine) -> Vec<String> {
    let tmp = tempfile::tempdir().unwrap();
    // SAFETY: tests run single-threaded (`--test-threads=1` for this crate in CI).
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
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let e = build(dir);
    let expected = baseline(sql, |d| build(d));
    let got = answer(&e, sql);
    assert_eq!(got.len(), expected.len(), "row count for {sql}");
    assert_eq!(got, expected, "answers for {sql}");
    let p = plan(&e, sql);
    if p.contains("__group_dim") {
        assert!(
            !p.contains("Cross Join"),
            "dimension join must stay equi, not cross: {p}"
        );
    }
}

fn assert_rewrite(sql: &str) {
    assert_same_sql_with(sql, &engine);
    let tmp = tempfile::tempdir().unwrap();
    let p = plan(&engine(tmp.path()), sql);
    assert!(
        p.contains("__group_dim") || p.contains("gby=[o_cust@"),
        "expected dimension pull-up in plan: {p}"
    );
}

#[test]
fn q10_shaped_sum_matches_baseline_and_rewrites() {
    assert_rewrite(Q10);
}

#[test]
fn q10_shaped_min_matches_baseline() {
    let sql = "SELECT c_name, min(l_price) FROM cust, ords, lines, nat \
               WHERE c_k = o_cust AND l_ord = o_k AND c_nat = n_k AND o_day >= 20 AND o_day < 80 AND l_flag = 'R' \
               GROUP BY c_name, c_k, c_nat, n_name, c_note ORDER BY 1";
    assert_same_sql_with(sql, &engine);
}

#[test]
fn q10_shaped_count_matches_baseline() {
    let sql = "SELECT c_name, count(l_price) FROM cust, ords, lines, nat \
               WHERE c_k = o_cust AND l_ord = o_k AND c_nat = n_k AND o_day >= 20 AND o_day < 80 AND l_flag = 'R' \
               GROUP BY c_name, c_k, c_nat, n_name, c_note ORDER BY 1";
    assert_same_sql_with(sql, &engine);
}

fn duplicate_key_engine(dir: &std::path::Path) -> Engine {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 128 << 20,
        threads: 2,
        spill: None,
    })
    .unwrap();
    let path = dir.join("cust.parquet");
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("c_k", DataType::Int64, true),
            Field::new("c_name", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(1), None])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    e.register_facts("cust", &[], vec![(path, len)], &[], (None, None))
        .unwrap();
    let line_path = dir.join("lines.parquet");
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("l_cust", DataType::Int64, true),
            Field::new("l_v", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None])),
            Arc::new(Int64Array::from(vec![10, 20])),
        ],
    )
    .unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&line_path).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&line_path).unwrap().len();
    e.register_facts("lines", &[], vec![(line_path, len)], &[], (None, None))
        .unwrap();
    e.set_small_statement_bytes(0);
    e
}

#[test]
fn duplicate_dimension_keys_and_null_join_keys() {
    let sql =
        "SELECT c_name, sum(l_v) FROM cust, lines WHERE c_k = l_cust GROUP BY c_name ORDER BY 1";
    assert_same_sql_with(sql, &duplicate_key_engine);
}

fn filtered_dim_engine(dir: &std::path::Path) -> Engine {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 128 << 20,
        threads: 2,
        spill: None,
    })
    .unwrap();
    let cust = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("c_k", DataType::Int64, false),
            Field::new("c_name", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 99])),
            Arc::new(StringArray::from(vec!["keep", "drop", "orphan"])),
        ],
    )
    .unwrap();
    write(&mut e, dir, "cust", cust);
    let nat = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("n_k", DataType::Int64, false),
            Field::new("n_name", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 1, 2])),
            Arc::new(StringArray::from(vec!["dup", "dup2", "lone"])),
        ],
    )
    .unwrap();
    write(&mut e, dir, "nat", nat);
    let lines = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("l_cust", DataType::Int64, false),
            Field::new("l_nat", DataType::Int64, false),
            Field::new("l_v", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![1, 2, 1])),
            Arc::new(Int64Array::from(vec![10, 100, 5])),
        ],
    )
    .unwrap();
    write(&mut e, dir, "lines", lines);
    e.set_small_statement_bytes(0);
    e
}

#[test]
fn filtered_dimension_rows_and_non_matching_keys() {
    let sql = "SELECT c_name, n_name, sum(l_v) FROM cust, lines, nat \
               WHERE c_k = l_cust AND l_nat = n_k AND c_name <> 'drop' \
               GROUP BY c_name, n_name ORDER BY 1, 2";
    assert_same_sql_with(sql, &filtered_dim_engine);
}
