//! A collected hash join on one integer key uses the direct-indexed `ArrayMap` when the key range
//! fits in 16 MiB, even where the build keys are sparse (vendor/datafusion-physical-plan).

use std::path::Path;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use burrmill::Engine;

/// A `parts` table of 2,000 rows with keys 0, 1000, ..., 1,999,000 and a `lines` table of
/// 200,000 rows over keys 0..2,000,000 with NULLs. 100 parts are named `green`.
fn fixture(dir: &Path, step: i64) -> (Engine, i64, i64) {
    let mut e = Engine::open_empty_budgeted(burrmill::Budget {
        memory_bytes: 256 << 20,
        threads: 4,
        spill: None,
    })
    .unwrap();
    let parts_schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let n_parts = 2_000i64;
    let parts_pk: Vec<i64> = (0..n_parts).map(|i| i * step).collect();
    let parts_name: Vec<String> = (0..n_parts)
        .map(|i| if i % 20 == 0 { "green".to_string() } else { "other".to_string() })
        .collect();
    let file = dir.join(format!("parts-{:064x}.parquet", 0));
    let batch = RecordBatch::try_new(
        parts_schema.clone(),
        vec![
            Arc::new(Int64Array::from(parts_pk.clone())) as ArrayRef,
            Arc::new(StringArray::from(parts_name.clone())) as ArrayRef,
        ],
    )
    .unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&file).unwrap(),
        parts_schema,
        None,
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&file).unwrap().len();
    e.register_facts("parts", &[], vec![(file, len)], &[], (None, None))
        .unwrap();

    let lines_schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]));
    let n_lines = 200_000i64;
    let line_pk: Vec<Option<i64>> = (0..n_lines)
        .map(|i| (i % 97 != 0).then_some((i * 37) % 2_000_000))
        .collect();
    let line_v: Vec<i64> = (0..n_lines).collect();
    let file = dir.join(format!("lines-{:064x}.parquet", 0));
    let batch = RecordBatch::try_new(
        lines_schema.clone(),
        vec![
            Arc::new(Int64Array::from(line_pk.clone())) as ArrayRef,
            Arc::new(Int64Array::from(line_v.clone())) as ArrayRef,
        ],
    )
    .unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&file).unwrap(),
        lines_schema,
        None,
    )
    .unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    let len = std::fs::metadata(&file).unwrap().len();
    e.register_facts("lines", &[], vec![(file, len)], &[], (None, None))
        .unwrap();

    let green: std::collections::HashSet<i64> = parts_pk
        .iter()
        .zip(parts_name.iter())
        .filter(|(_, n)| n.as_str() == "green")
        .map(|(k, _)| *k)
        .collect();
    let (mut c, mut s) = (0i64, 0i64);
    for (k, v) in line_pk.iter().zip(line_v.iter()) {
        if let Some(k) = k {
            if green.contains(k) {
                c += 1;
                s += *v;
            }
        }
    }
    (e, c, s)
}

fn plan(e: &Engine, sql: &str) -> String {
    let mut out = String::new();
    for b in e.sql(&format!("EXPLAIN ANALYZE {sql}")).unwrap() {
        if let Ok(rows) = burrmill::df::encode::rows(&b) {
            for r in rows {
                out.push_str(&r.to_string());
                out.push('\n');
            }
        }
    }
    out.replace("\\n", "\n")
}

fn answer(e: &Engine, sql: &str) -> Vec<String> {
    e.sql(sql)
        .unwrap_or_else(|err| panic!("{sql}\n{err}"))
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .map(|r| r.to_string())
        .collect()
}

#[test]
fn a_collected_join_on_a_sparse_bounded_key_range_uses_the_direct_map() {
    let tmp = tempfile::tempdir().unwrap();
    let (e, c, s) = fixture(tmp.path(), 1_000);
    let sql = "SELECT count(*) AS c, CAST(sum(l.v) AS BIGINT) AS s FROM parts p \
               JOIN lines l ON p.pk = l.pk WHERE p.name LIKE '%green%'";
    assert_eq!(answer(&e, sql), [format!(r#"{{"c":{c},"s":{s}}}"#)]);
    let p = plan(&e, sql);
    let join = p
        .lines()
        .find(|l| l.contains("HashJoinExec"))
        .unwrap_or_else(|| panic!("no hash join in {p}"));
    assert!(join.contains("mode=CollectLeft"), "{join}");
    assert!(join.contains("array_map_created_count=1"), "{join}");
}

#[test]
fn a_key_range_over_the_cap_keeps_the_hash_map() {
    let tmp = tempfile::tempdir().unwrap();
    let (e, _, _) = fixture(tmp.path(), 5_000_000);
    let sql = "SELECT count(*) AS c FROM parts p JOIN lines l ON p.pk = l.pk \
               WHERE p.name LIKE '%green%'";
    let _ = answer(&e, sql);
    let p = plan(&e, sql);
    let join = p
        .lines()
        .find(|l| l.contains("HashJoinExec"))
        .unwrap_or_else(|| panic!("no hash join in {p}"));
    assert!(join.contains("mode=CollectLeft"), "{join}");
    assert!(join.contains("array_map_created_count=0"), "{join}");
}
