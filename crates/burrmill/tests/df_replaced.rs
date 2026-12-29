//! A file replaced under its path by one of the same length, while a table is bound to it, is read
//! by its own footer: no row group or page is pruned by the old file's statistics.
#![cfg(all(feature = "datafusion", unix))]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use burrmill::{Engine, SealedSegments};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

const ROWS: i64 = 16384;

/// `(k, i + 1_000_000)` over `ROWS` rows, `k` rising or falling, so both files are one length.
fn write_as(path: &Path, rising: bool, group: usize, page: usize, rows: i64, columns: [&str; 2]) {
    let schema = Arc::new(Schema::new(
        columns
            .map(|c| Field::new(c, DataType::Int64, false))
            .to_vec(),
    ));
    let k = (0..rows).map(|i| if rising { i } else { rows - 1 - i });
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(k)),
            Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|i| i + 1_000_000),
            )),
        ],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .set_max_row_group_row_count(Some(group))
        .set_data_page_row_count_limit(page)
        .set_write_batch_size(page)
        .build();
    let f = std::fs::File::create(path).unwrap();
    let mut w = ArrowWriter::try_new(f, schema, Some(props)).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// `t.parquet` rising, and a falling one of the same length to put in its place.
fn pair(dir: &Path, group: usize, page: usize, rows: i64) -> (PathBuf, PathBuf) {
    let (t, b) = (dir.join("t.parquet"), dir.join("b.parquet"));
    write_as(&t, true, group, page, rows, ["k", "v"]);
    // Past the coarsest file-time tick.
    std::thread::sleep(std::time::Duration::from_millis(20));
    write_as(&b, false, group, page, rows, ["k", "v"]);
    assert_eq!(len(&t), len(&b), "the fixture must not differ in length");
    (t, b)
}

fn len(p: &Path) -> u64 {
    std::fs::metadata(p).unwrap().len()
}

fn rows(e: &Engine, sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    e.sql_for_each(sql, |b| {
        for r in 0..b.num_rows() {
            let row: Vec<String> = b
                .columns()
                .iter()
                .map(|c| array_value_to_string(c, r).unwrap())
                .collect();
            out.push(row.join(","));
        }
        Ok(())
    })
    .unwrap();
    out
}

const POINT: &str = "SELECT k, v FROM t WHERE k = 5";
const BEFORE: &str = "5,1000005";
const AFTER: &str = "5,1016378";

fn shell(t: &Path) -> Engine {
    Engine::builder().parquet(t, "t").open().unwrap()
}

fn declared() -> Vec<(String, String)> {
    vec![("k".into(), "int64".into()), ("v".into(), "int64".into())]
}

fn bind(e: &mut Engine, t: &Path) {
    let files = vec![(t.to_path_buf(), len(t))];
    e.register_facts("t", &declared(), files, &[], (None, None))
        .unwrap();
}

fn replaced_between_statements(group: usize, page: usize, e: impl Fn(&Path) -> Engine) {
    let tmp = tempfile::tempdir().unwrap();
    let (t, b) = pair(tmp.path(), group, page, ROWS);
    let e = e(&t);
    assert_eq!(rows(&e, POINT), [BEFORE]);
    std::fs::rename(&b, &t).unwrap();
    assert_eq!(rows(&e, POINT), [AFTER]);
    assert_eq!(rows(&e, POINT), [AFTER]);
}

#[test]
fn row_groups_in_the_shell() {
    replaced_between_statements(2048, 20_000, shell);
}

#[test]
fn pages_in_the_shell() {
    replaced_between_statements(ROWS as usize, 512, shell);
}

#[test]
fn a_host_that_has_not_bound_again() {
    replaced_between_statements(2048, 20_000, |t| {
        let mut e = Engine::open_empty().unwrap();
        bind(&mut e, t);
        e
    });
}

#[test]
fn a_host_that_binds_again() {
    let tmp = tempfile::tempdir().unwrap();
    let (t, b) = pair(tmp.path(), 2048, 20_000, ROWS);
    let mut e = Engine::open_empty().unwrap();
    bind(&mut e, &t);
    assert_eq!(rows(&e, POINT), [BEFORE]);
    std::fs::rename(&b, &t).unwrap();
    bind(&mut e, &t);
    assert_eq!(rows(&e, POINT), [AFTER]);
}

#[test]
fn binding_again_takes_the_new_columns() {
    let tmp = tempfile::tempdir().unwrap();
    let t = tmp.path().join("t.parquet");
    write_as(&t, true, 2048, 20_000, ROWS, ["k", "v"]);
    let mut e = Engine::open_empty().unwrap();
    bind(&mut e, &t);
    assert_eq!(rows(&e, POINT), [BEFORE]);
    std::thread::sleep(std::time::Duration::from_millis(20));
    write_as(&t, true, 2048, 20_000, ROWS, ["k", "w"]);
    let declared = [("k".to_string(), "int64".to_string())];
    let files = vec![(t.clone(), len(&t))];
    let err = e.sql_for_each(POINT, |_| Ok(())).unwrap_err().to_string();
    assert!(err.contains("its columns differ"), "{err}");
    e.register_facts("t", &declared, files, &[], (None, None))
        .unwrap();
    assert_eq!(rows(&e, "SELECT k, w FROM t WHERE k = 5"), [BEFORE]);
}

#[test]
fn statistics_are_not_kept_past_the_file() {
    let tmp = tempfile::tempdir().unwrap();
    let t = tmp.path().join("t.parquet");
    write_as(&t, true, 2048, 20_000, ROWS, ["k", "v"]);
    let e = shell(&t);
    assert_eq!(rows(&e, "SELECT count(*), max(k) FROM t"), ["16384,16383"]);
    std::thread::sleep(std::time::Duration::from_millis(20));
    write_as(&t, true, 2048, 20_000, 100, ["k", "v"]);
    assert_eq!(rows(&e, "SELECT count(*), max(k) FROM t"), ["100,99"]);
}

#[test]
fn a_replacement_with_other_columns_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let t = tmp.path().join("t.parquet");
    write_as(&t, true, 2048, 20_000, ROWS, ["k", "v"]);
    let e = shell(&t);
    assert_eq!(rows(&e, POINT), [BEFORE]);
    std::thread::sleep(std::time::Duration::from_millis(20));
    write_as(&t, true, 2048, 20_000, ROWS, ["k", "w"]);
    let err = e.sql_for_each(POINT, |_| Ok(())).unwrap_err().to_string();
    assert!(err.contains("its columns differ"), "{err}");
}

#[test]
fn a_file_replaced_mid_statement_is_an_error() {
    let tmp = tempfile::tempdir().unwrap();
    let rows = 1 << 20;
    let (t, b) = pair(tmp.path(), 8192, 20_000, rows);
    let e = shell(&t);
    let mut replaced = false;
    let out = e.sql_for_each("SELECT k, v FROM t", |_| {
        if !replaced {
            std::fs::rename(&b, &t).unwrap();
            replaced = true;
        }
        Ok(())
    });
    let err = out.unwrap_err().to_string();
    assert!(err.contains("changed while the statement"), "{err}");
}

#[test]
fn the_owned_folds_footers_are_read_again() {
    let tmp = tempfile::tempdir().unwrap();
    let t = tmp.path().join("t.parquet");
    write_as(&t, true, 2048, 20_000, ROWS, ["k", "v"]);
    let segments = SealedSegments::from_files("t", [t.clone()]);
    let first = segments.morsels().unwrap();
    assert!(Arc::ptr_eq(&first, &segments.morsels().unwrap()));
    std::thread::sleep(std::time::Duration::from_millis(20));
    write_as(&t, true, 2048, 20_000, 100, ["k", "v"]);
    let second = segments.morsels().unwrap();
    assert_eq!(second.iter().map(|m| m.len).sum::<usize>(), 100);
}
