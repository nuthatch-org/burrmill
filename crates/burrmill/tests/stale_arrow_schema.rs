//! #754: a footer whose `ARROW:schema` no longer names the file's columns (DuckDB #23053).
//!
//! The original is `repro.parquet` from the issue (2.1 MB, mostly a bloom filter): anonymised
//! column names in the footer, `max_quality_score` and friends still in `ARROW:schema`. DuckDB
//! 2.0.1 answers 1 to all three of its queries; these fixtures reproduce the mismatch in miniature
//! and hold the same three.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, DictionaryArray, Int64Array, LargeStringArray, RecordBatch,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Int32Type, Schema, TimeUnit};
use burrmill::Engine;
use burrmill::segment::SealedSegments;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::{ARROW_SCHEMA_META_KEY, ArrowWriter, encode_arrow_schema};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;

const QUERIES: [&str; 3] = [
    r#"SELECT count(*) FROM r WHERE "value_blob_column" = "value_blob_column""#,
    r#"SELECT count(*) FROM r a JOIN r b ON a."value_blob_column" = b."value_blob_column""#,
    r#"SELECT count(*) FROM r a JOIN r b ON a."value_blob_column"::BLOB = b."value_blob_column"::BLOB"#,
];

fn batch() -> RecordBatch {
    RecordBatch::try_from_iter([
        ("f00_", Arc::new(Int64Array::from(vec![7])) as ArrayRef),
        (
            "value_blob_column",
            Arc::new(BinaryArray::from_vec(vec![b"abc"])),
        ),
    ])
    .unwrap()
}

/// `batch`, with `hint` as the value of `ARROW:schema` in place of what the writer would put there.
fn write(path: &Path, batch: &RecordBatch, hint: String) {
    let props = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![KeyValue::new(
            ARROW_SCHEMA_META_KEY.to_string(),
            hint,
        )]))
        .build();
    let options = ArrowWriterOptions::new()
        .with_properties(props)
        .with_skip_arrow_metadata(true);
    let file = std::fs::File::create(path).unwrap();
    let mut w = ArrowWriter::try_new_with_options(file, batch.schema(), options).unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
}

fn hint(names: &[&str]) -> String {
    let fields: Vec<Field> = names
        .iter()
        .map(|n| Field::new(*n, DataType::Binary, true))
        .collect();
    encode_arrow_schema(&Schema::new(fields))
}

fn stale(path: &Path) {
    write(
        path,
        &batch(),
        hint(&["max_quality_score", "value_blob_column"]),
    );
}

fn open(path: &Path, strict: bool) -> burrmill::error::Result<Engine> {
    let engine = Engine::builder().parquet(path, "r").open()?;
    engine.set_strict_decimals(strict);
    Ok(engine)
}

fn count(engine: &Engine, sql: &str) -> i64 {
    let out = engine.sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let column = out[0].column(0).as_any().downcast_ref::<Int64Array>();
    column.unwrap().value(0)
}

#[test]
fn a_stale_arrow_schema_reads_by_its_native_schema() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r.parquet");
    // Renamed, and one column short: the two ways parquet rejects the root of a hint.
    for names in [
        &["max_quality_score", "value_blob_column"][..],
        &["value_blob_column"],
    ] {
        write(&path, &batch(), hint(names));
        for strict in [false, true] {
            let engine = open(&path, strict).unwrap();
            for q in QUERIES {
                assert_eq!(count(&engine, q), 1, "{q} strict={strict}");
            }
            let row = engine.sql("SELECT * FROM r WHERE f00_ = 7").unwrap();
            assert_eq!(row[0].schema().field(0).name(), "f00_");
            assert_eq!(row[0].num_rows(), 1);
        }
    }
}

#[test]
fn only_the_stale_file_of_a_table_falls_back() {
    let dir = tempfile::tempdir().unwrap();
    let healthy = batch();
    let healthy_hint = encode_arrow_schema(&healthy.schema());
    write(&dir.path().join("a.parquet"), &healthy, healthy_hint);
    stale(&dir.path().join("b.parquet"));
    let engine = open(dir.path(), false).unwrap();
    assert_eq!(count(&engine, "SELECT count(f00_) FROM r"), 2);
    assert_eq!(count(&engine, QUERIES[1]), 4);
}

#[test]
fn every_way_in_reads_a_stale_file() {
    let dir = tempfile::tempdir().unwrap();
    let segments = dir.path().join("segments");
    std::fs::create_dir(&segments).unwrap();
    let path = segments.join("r-0001.parquet");
    stale(&path);

    let nest = Engine::builder().nest(dir.path()).open().unwrap();
    assert_eq!(count(&nest, QUERIES[1]), 1);

    let mut loaded = Engine::open_empty().unwrap();
    assert_eq!(loaded.load_parquet("r", &path).unwrap(), 1);
    assert_eq!(count(&loaded, QUERIES[1]), 1);

    let fold = SealedSegments::from_files("r", [path]);
    assert_eq!(fold.morsels().unwrap().len(), 1);

    let store = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
    let remote = futures::executor::block_on(
        Engine::builder()
            .parquet_store(Arc::new(store), "segments", "r")
            .open_async(),
    )
    .unwrap();
    assert_eq!(count(&remote, QUERIES[1]), 1);
}

#[test]
fn a_valid_arrow_schema_keeps_its_arrow_types() {
    let zone: Arc<str> = "+02:00".into();
    let batch = RecordBatch::try_from_iter([
        (
            "at",
            Arc::new(TimestampMicrosecondArray::from(vec![1]).with_timezone(Arc::clone(&zone)))
                as ArrayRef,
        ),
        ("large", Arc::new(LargeStringArray::from(vec!["x"]))),
        (
            "dict",
            Arc::new(["y"].into_iter().collect::<DictionaryArray<Int32Type>>()),
        ),
    ])
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r.parquet");
    write(&path, &batch, encode_arrow_schema(&batch.schema()));

    // `load_parquet` hands back the file's own types; a scan coerces some for every file alike.
    for strict in [false, true] {
        let mut engine = Engine::open_empty().unwrap();
        engine.set_strict_decimals(strict);
        engine.load_parquet("r", &path).unwrap();
        let out = engine.sql("SELECT * FROM r").unwrap();
        let schema = out[0].schema();
        assert_eq!(
            schema.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(&zone)))
        );
        assert_eq!(schema.field(1).data_type(), &DataType::LargeUtf8);
        assert!(matches!(
            schema.field(2).data_type(),
            DataType::Dictionary(..)
        ));
        let scanned = open(&path, strict).unwrap();
        assert_eq!(
            count(&scanned, "SELECT count(*) FROM r WHERE large = 'x'"),
            1
        );
    }
}

fn refused(path: &Path, what: &str) {
    for strict in [false, true] {
        let answer = open(path, strict).and_then(|e| e.sql("SELECT * FROM r"));
        assert!(answer.is_err(), "{what} strict={strict} answered");
    }
}

#[test]
fn what_is_broken_still_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let path: PathBuf = dir.path().join("r.parquet");

    for (bad, what) in [
        ("not base64 !", "an undecodable hint"),
        ("bm90IGFuIGFycm93IHNjaGVtYQ==", "a hint that is not Arrow"),
    ] {
        write(&path, &batch(), bad.to_string());
        refused(&path, what);
    }

    stale(&path);
    let good = std::fs::read(&path).unwrap();
    std::fs::write(&path, &good[..good.len() - 9]).unwrap();
    refused(&path, "a truncated file");

    let mut bytes = good.clone();
    let n = bytes.len();
    let footer = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap()) as usize;
    bytes[n - 8 - footer..n - 8].fill(0xff);
    std::fs::write(&path, &bytes).unwrap();
    refused(&path, "a corrupt footer");

    // The footer is sound and its hint stale, so the fallback is taken and the page still fails.
    let mut bytes = good;
    bytes[4..24].fill(0xff);
    std::fs::write(&path, &bytes).unwrap();
    refused(&path, "a corrupt page under a stale hint");
}
