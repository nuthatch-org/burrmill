//! A group-by on a column the Parquet files are already ordered by runs one group at a time.
//!
//! Two files meet on a key, so each partition's running total for that key is only part of it. The
//! combined answer has to match one thread, which sees the key whole, and an unordered file stays
//! on the hash aggregate.

use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::{Budget, Engine};

fn write(dir: &Path, name: &str, k: Vec<i64>, v: Vec<i64>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(k)) as ArrayRef,
            Arc::new(Int64Array::from(v)),
        ],
    )
    .unwrap();
    let f = std::fs::File::create(dir.join(format!("t-{name}.parquet"))).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(f, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

fn engine(dir: &Path, threads: usize) -> Engine {
    let e = Engine::builder()
        .segments(dir)
        .threads(threads)
        .budget(Budget {
            memory_bytes: 256 << 20,
            threads,
            spill: None,
        })
        .open()
        .unwrap();
    e.set_small_statement_bytes(0);
    e
}

fn rows(e: &Engine, sql: &str) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for b in e.sql(sql).unwrap_or_else(|err| panic!("{sql}\n{err}")) {
        let cols: Vec<ArrayRef> = b
            .columns()
            .iter()
            .map(|c| arrow::compute::cast(c, &DataType::Utf8).unwrap())
            .collect();
        for i in 0..b.num_rows() {
            out.push(
                cols.iter()
                    .map(|c| {
                        c.as_any()
                            .downcast_ref::<StringArray>()
                            .unwrap()
                            .value(i)
                            .to_string()
                    })
                    .collect(),
            );
        }
    }
    out
}

fn plan(e: &Engine, sql: &str) -> String {
    for b in e.sql(&format!("EXPLAIN {sql}")).unwrap() {
        let kind = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let plans = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..plans.len() {
            if kind.value(i) == "physical_plan" {
                return plans.value(i).to_string();
            }
        }
    }
    panic!("no physical plan");
}

const SQL: &str = "SELECT k, sum(v) AS s, count(v) AS c FROM t GROUP BY k ORDER BY k";

#[test]
fn a_key_split_across_sorted_files_is_one_group() {
    let dir = tempfile::tempdir().unwrap();
    // 2 is the last key of the first file and the first of the second.
    write(dir.path(), "a", vec![1, 1, 2], vec![10, 5, 3]);
    write(dir.path(), "b", vec![2, 3], vec![4, 7]);
    let one = rows(&engine(dir.path(), 1), SQL);
    let many = rows(&engine(dir.path(), 4), SQL);
    assert_eq!(
        one,
        vec![
            vec!["1".to_string(), "15".to_string(), "2".to_string()],
            vec!["2".to_string(), "7".to_string(), "2".to_string()],
            vec!["3".to_string(), "7".to_string(), "1".to_string()],
        ]
    );
    assert_eq!(many, one);
    let p = plan(&engine(dir.path(), 4), SQL);
    assert!(
        p.contains("RunningGroupsExec"),
        "sorted files were hashed:\n{p}"
    );
}

#[test]
fn an_unsorted_file_keeps_the_hash_aggregate() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a", vec![2, 1, 2, 3], vec![1, 4, 5, 6]);
    let e = engine(dir.path(), 2);
    let p = plan(&e, SQL);
    assert!(
        !p.contains("RunningGroupsExec"),
        "unsorted input was streamed:\n{p}"
    );
    assert_eq!(
        rows(&e, SQL),
        vec![
            vec!["1".to_string(), "4".to_string(), "1".to_string()],
            vec!["2".to_string(), "6".to_string(), "2".to_string()],
            vec!["3".to_string(), "6".to_string(), "1".to_string()],
        ]
    );
}
