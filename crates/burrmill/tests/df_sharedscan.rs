//! Two reads of the same columns under the same filter decode them once (TPC-H Q21's shape).

use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::{Budget, Engine};
use parquet::arrow::ArrowWriter;

const KEYS: i64 = 400_000;

/// Each key twice. `s` differs within an odd key; `r > c` holds for the first row of every key,
/// and for the second of those divisible by 3.
fn write(path: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Int64, false),
        Field::new("c", DataType::Int64, false),
        Field::new("r", DataType::Int64, false),
    ]));
    let mut w =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema.clone(), None).unwrap();
    for pass in 0..2i64 {
        let k: Vec<i64> = (0..KEYS).map(|i| (i * 7919) % KEYS).collect();
        let s: Vec<i64> = k
            .iter()
            .map(|k| if k % 2 == 0 { 5 } else { pass })
            .collect();
        let c = vec![10i64; k.len()];
        let r: Vec<i64> = k
            .iter()
            .map(|k| if pass == 0 || k % 3 == 0 { 11 } else { 9 })
            .collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(k)),
                Arc::new(Int64Array::from(s)),
                Arc::new(Int64Array::from(c)),
                Arc::new(Int64Array::from(r)),
            ],
        )
        .unwrap();
        w.write(&batch).unwrap();
    }
    w.close().unwrap();
}

/// The keys the asking side is joined to, a thousandth of them, which the join's filter hands to
/// the first read of `t`.
fn write_keys(path: &Path) {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let mut w =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema.clone(), None).unwrap();
    let k: Vec<i64> = (0..KEYS).filter(|k| k % 1000 == 1).collect();
    w.write(&RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(k))]).unwrap())
        .unwrap();
    w.close().unwrap();
}

/// TPC-H Q21's three reads of one table: the late rows of the asking side, a key's other rows, and
/// its other late rows.
const Q21_SHAPE: &str = "SELECT count(*) AS n FROM t l1, d WHERE d.k = l1.k AND l1.r > l1.c \
    AND EXISTS (SELECT 1 FROM t l2 WHERE l2.k = l1.k AND l2.s <> l1.s) \
    AND NOT EXISTS (SELECT 1 FROM t l3 WHERE l3.k = l1.k AND l3.s <> l1.s AND l3.r > l3.c)";

fn engine(file: &Path, memory_bytes: usize, spill: &Path) -> Engine {
    let d = file.with_file_name("d.parquet");
    write_keys(&d);
    Engine::builder()
        .parquet(file, "t")
        .parquet(&d, "d")
        .budget(Budget {
            memory_bytes,
            threads: 4,
            spill: Some((spill.to_path_buf(), 4 << 30)),
        })
        .open()
        .unwrap()
}

fn count(e: &Engine, sql: &str) -> i64 {
    let b = e.sql(sql).unwrap();
    b[0].column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

fn analyzed(e: &Engine, sql: &str) -> String {
    let b = e.sql(&format!("EXPLAIN ANALYZE {sql}")).unwrap();
    arrow::util::pretty::pretty_format_batches(&b)
        .unwrap()
        .to_string()
}

/// A metric summed over the plan's nodes.
fn metric(plan: &str, name: &str) -> u64 {
    plan.match_indices(&format!("{name}="))
        .map(|(at, _)| {
            plan[at + name.len() + 1..]
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
                .parse::<u64>()
                .unwrap()
        })
        .sum()
}

/// Rows `l1` keeps. An even key's two rows share a supplier, so neither has another. An odd key's
/// first row is late, and has the second as another supplier's row; it is kept unless the second is
/// late too, which it is when `k % 3 == 0`. The second row is late only then, and the first, late
/// and of another supplier, is there for it, so it is not kept.
fn expected() -> i64 {
    (0..KEYS)
        .filter(|k| k % 1000 == 1 && k % 2 == 1 && k % 3 != 0)
        .count() as i64
}

#[test]
fn two_reads_of_one_table_decode_once() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("t.parquet");
    write(&file);
    let spill = tmp.path().join("spill");
    std::fs::create_dir(&spill).unwrap();
    let e = engine(&file, 512 << 20, &spill);
    let plan = analyzed(&e, Q21_SHAPE);
    assert!(plan.contains("SharedScanExec"), "{plan}");
    assert!(metric(&plan, "shared_read") > 0, "{plan}");
    assert_eq!(metric(&plan, "shared_fell_back"), 0, "{plan}");
    assert_eq!(count(&e, Q21_SHAPE), expected());
}
