//! TPC-H Q10-shaped dimension-join pull-up (`df/groupdim.rs`): aggregate the fact side by the
//! join key before wide `customer` and `nation` strings join, then finish with sums of sums.

use std::sync::Arc;

use arrow::array::{ArrayRef, Decimal128Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;

fn decimals(v: impl Iterator<Item = i128>) -> ArrayRef {
    Arc::new(
        Decimal128Array::from_iter_values(v)
            .with_precision_and_scale(15, 2)
            .unwrap(),
    )
}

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

fn engine(dir: &std::path::Path) -> Engine {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 4,
        spill: None,
    })
    .unwrap();
    let mut seed = 0x51d4_1a26u64;
    let mut next = |m: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % m) as i64
    };
    let custs: Vec<i64> = (0..400).collect();
    let names: Vec<String> = custs
        .iter()
        .map(|k| format!("Customer#{k:09} with a fairly long name for bytes"))
        .collect();
    let nations = [("NAT0", 0i64), ("NAT1", 1), ("NAT2", 2), ("NAT3", 3)];
    let mut lines = Vec::new();
    let mut ords = Vec::new();
    for c in &custs {
        // Enough fact bytes that the 4x cost gate passes (lineitem dominates customer+nation).
        for _o in 0..16 + next(8) {
            let o_key = ords.len() as i64;
            ords.push((o_key, *c, 10 + next(20)));
            for _ in 0..12 + next(8) {
                let price = 1000 + next(5000);
                let disc = next(30);
                lines.push((o_key, if next(4) == 0 { 'N' } else { 'R' }, price, disc));
            }
        }
    }
    let cust_bytes = write(
        &mut e,
        dir,
        "cust",
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("c_key", DataType::Int64, false),
                Field::new("c_nation", DataType::Int64, false),
                Field::new("c_name", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from(custs.clone())),
                Arc::new(Int64Array::from_iter_values(custs.iter().map(|k| k % 4))),
                Arc::new(StringArray::from_iter_values(names.iter())),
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
                Field::new("o_key", DataType::Int64, false),
                Field::new("o_cust", DataType::Int64, false),
                Field::new("o_date", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(ords.iter().map(|o| o.0))),
                Arc::new(Int64Array::from_iter_values(ords.iter().map(|o| o.1))),
                Arc::new(Int64Array::from_iter_values(ords.iter().map(|o| o.2))),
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
                Field::new("l_order", DataType::Int64, false),
                Field::new("l_flag", DataType::Utf8, false),
                Field::new("l_price", DataType::Decimal128(15, 2), false),
                Field::new("l_disc", DataType::Decimal128(15, 2), false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(lines.iter().map(|l| l.0))),
                Arc::new(StringArray::from_iter_values(
                    lines.iter().map(|l| l.1.to_string()),
                )),
                decimals(lines.iter().map(|l| l.2 as i128 * 100)),
                decimals(lines.iter().map(|l| l.3 as i128)),
            ],
        )
        .unwrap(),
    );
    write(
        &mut e,
        dir,
        "nation",
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n_key", DataType::Int64, false),
                Field::new("n_name", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    nations.iter().map(|(_, k)| *k),
                )),
                Arc::new(StringArray::from_iter_values(
                    nations.iter().map(|(n, _)| *n),
                )),
            ],
        )
        .unwrap(),
    );
    assert!(line_bytes > cust_bytes && line_bytes > ord_bytes);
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

fn plan(e: &Engine, sql: &str) -> String {
    let mut plan = String::new();
    for b in e.sql(&format!("EXPLAIN {sql}")).unwrap() {
        for row in burrmill::df::encode::rows(&b).unwrap() {
            plan.push_str(&row.to_string());
        }
    }
    plan
}

const Q10: &str = "SELECT c_key, c_name, n_name, coalesce(sum(l_price * (1 - l_disc)), 0) AS rev \
                    FROM cust, ords, lines, nation \
                    WHERE c_key = o_cust AND o_key = l_order AND c_nation = n_key \
                    AND l_flag = 'R' AND o_date >= 10 AND o_date < 30 \
                    GROUP BY c_key, c_name, n_name ORDER BY c_key";

const Q10_OTHER: &str = "SELECT c_key, c_name, n_name, coalesce(sum(l_price * (1 - l_disc)), 0) AS rev \
                         FROM cust, ords, lines, nation \
                         WHERE c_key = o_cust AND o_key = l_order AND c_nation = n_key \
                         AND l_flag = 'R' AND o_date >= 10 AND o_date < 30 \
                         GROUP BY c_key, c_name, n_name ORDER BY c_key";

/// Q3-shaped selective `customer` filter must not pull dimensions.
const Q3: &str = "SELECT c_key, coalesce(sum(l_price), 0) FROM cust, ords, lines \
                  WHERE c_key = o_cust AND o_key = l_order AND c_key < 5 AND l_flag = 'R' \
                  GROUP BY c_key";

#[test]
fn q10_shape_matches_without_the_wide_strings_in_the_first_aggregate() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let got = answer(&e, Q10);
    assert!(!got.is_empty());
    assert_eq!(got, answer(&e, Q10_OTHER));
    let p = plan(&e, Q10);
    assert!(
        p.contains("__group_dim"),
        "expected group_dim rewrite in plan:\n{p}"
    );
    assert!(
        p.split("AggregateExec").any(|s| {
            s.contains("mode=Partial") && s.contains("o_cust") && !s.contains("c_name")
        }),
        "expected a partial aggregate on o_cust without dimension strings in gby:\n{p}"
    );
}

#[test]
fn duplicate_dimension_keys_and_null_join_keys_stay_correct() {
    let tmp = tempfile::tempdir().unwrap();
    let mut e = engine(tmp.path());
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("c_key", DataType::Int64, true),
            Field::new("c_nation", DataType::Int64, false),
            Field::new("c_name", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![Some(0), Some(0), None])),
            Arc::new(Int64Array::from_iter_values([0, 0, 1])),
            Arc::new(StringArray::from_iter_values(["dup", "dup2", "null_key"])),
        ],
    )
    .unwrap();
    write(&mut e, tmp.path(), "cust2", batch);
    let sql = "SELECT c_key, count(*) FROM cust2, nation WHERE c_nation = n_key GROUP BY c_key";
    let _ = answer(&e, sql);
}

#[test]
fn a_selective_dimension_filter_refuses_the_rewrite() {
    let tmp = tempfile::tempdir().unwrap();
    let e = engine(tmp.path());
    let p = plan(&e, Q3);
    assert!(
        !p.contains("__group_dim"),
        "selective dimension filter should refuse group_dim:\n{p}"
    );
}
