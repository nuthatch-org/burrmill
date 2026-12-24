//! The C ABI as a C caller sees it.

use std::ffi::{CStr, CString, c_char};
use std::mem::MaybeUninit;
use std::path::Path;
use std::ptr;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int64Array, RecordBatch, RecordBatchReader, StringArray};
use arrow::datatypes::DataType;
use arrow::ffi_stream::{ArrowArrayStreamReader, FFI_ArrowArrayStream};
use burrmill_c::BurrmillStatus as S;
use burrmill_c::*;
use parquet::arrow::ArrowWriter;

fn write(dir: &Path, values: &[Option<i64>]) {
    let batch = RecordBatch::try_from_iter([(
        "value",
        Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
    )])
    .unwrap();
    let file = std::fs::File::create(dir.join("part-0.parquet")).unwrap();
    let mut w = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

fn c(s: &str) -> CString {
    CString::new(s).unwrap()
}

/// The string at `p`, released.
fn take(p: *mut c_char) -> String {
    assert!(!p.is_null());
    let s = unsafe { CStr::from_ptr(p) }.to_str().unwrap().to_string();
    unsafe { burrmill_string_free(p) };
    s
}

fn open(dir: &Path) -> *mut BurrmillEngine {
    let path = c(dir.to_str().unwrap());
    let (mut engine, mut error) = (ptr::null_mut(), ptr::null_mut());
    let status = unsafe { burrmill_open(path.as_ptr(), c("t").as_ptr(), &mut engine, &mut error) };
    assert_eq!(status, S::Ok);
    assert!(error.is_null());
    engine
}

type Query = unsafe extern "C" fn(
    *const BurrmillEngine,
    *const c_char,
    *mut FFI_ArrowArrayStream,
    *mut *mut c_char,
) -> S;

fn read(stream: MaybeUninit<FFI_ArrowArrayStream>) -> (DataType, Vec<RecordBatch>) {
    let reader = ArrowArrayStreamReader::try_new(unsafe { stream.assume_init() }).unwrap();
    let first = reader.schema().field(0).data_type().clone();
    (first, reader.map(Result::unwrap).collect())
}

fn query(
    f: Query,
    e: *mut BurrmillEngine,
    sql: &str,
) -> Result<(DataType, Vec<RecordBatch>), (S, String)> {
    let mut stream = MaybeUninit::uninit();
    let mut error = ptr::null_mut();
    match unsafe { f(e, c(sql).as_ptr(), stream.as_mut_ptr(), &mut error) } {
        S::Ok => Ok(read(stream)),
        status => Err((status, take(error))),
    }
}

#[test]
fn answers_arrive_as_arrow_streams() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), &[Some(40), None, Some(2)]);
    let e = open(dir.path());

    let (kind, batches) = query(burrmill_sql, e, "SELECT sum(value) AS s FROM t").unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    assert_ne!(kind, DataType::Utf8);

    let (kind, batches) =
        query(burrmill_sql_text, e, "SELECT value FROM t ORDER BY value").unwrap();
    assert_eq!(kind, DataType::Utf8);
    let got: Vec<Option<String>> = batches
        .iter()
        .flat_map(|b| {
            let column = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            column
                .iter()
                .map(|v| v.map(str::to_string))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(got, [Some("2".into()), Some("40".into()), None]);

    // No rows still has a schema.
    let (_, batches) = query(burrmill_sql_text, e, "SELECT value FROM t WHERE value > 99").unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 0);

    // A stream outlives its engine.
    let mut stream = MaybeUninit::uninit();
    let mut error = ptr::null_mut();
    let sql = c("SELECT value FROM t");
    let status = unsafe { burrmill_sql(e, sql.as_ptr(), stream.as_mut_ptr(), &mut error) };
    assert_eq!(status, S::Ok);
    unsafe { burrmill_close(e) };
    assert_eq!(
        read(stream).1.iter().map(|b| b.num_rows()).sum::<usize>(),
        3
    );
}

#[test]
fn a_receipt_verifies_until_the_data_changes() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), &[Some(40), Some(2)]);
    let e = open(dir.path());

    let sql = c("SELECT sum(value) FROM t");
    let mut stream = MaybeUninit::uninit();
    let (mut receipt, mut error) = (ptr::null_mut(), ptr::null_mut());
    let status = unsafe {
        burrmill_receipt(
            e,
            sql.as_ptr(),
            stream.as_mut_ptr(),
            &mut receipt,
            &mut error,
        )
    };
    assert_eq!(status, S::Ok);
    assert_eq!(read(stream).1[0].num_rows(), 1);
    let receipt = c(&take(receipt));

    // The answer is optional.
    let mut second = ptr::null_mut();
    let status =
        unsafe { burrmill_receipt(e, sql.as_ptr(), ptr::null_mut(), &mut second, &mut error) };
    assert_eq!(status, S::Ok);
    assert_eq!(take(second), receipt.to_str().unwrap());

    let verify = |e| {
        let mut error = ptr::null_mut();
        match unsafe { burrmill_verify(e, receipt.as_ptr(), &mut error) } {
            S::Ok => (S::Ok, String::new()),
            status => (status, take(error)),
        }
    };
    assert_eq!(verify(e).0, S::Ok);
    unsafe { burrmill_close(e) };

    write(dir.path(), &[Some(40), Some(3)]);
    let e = open(dir.path());
    let (status, message) = verify(e);
    assert_eq!(status, S::Unverified, "{message}");
    unsafe { burrmill_close(e) };
}

#[test]
fn failures_are_statuses_with_messages() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), &[Some(i64::MAX)]);
    let e = open(dir.path());
    let fails = |sql| query(burrmill_sql, e, sql).unwrap_err().0;

    assert_eq!(fails("SELEC"), S::Parse);
    assert_eq!(fails("DROP TABLE t"), S::NotAllowed);
    assert_eq!(fails("SELECT nothing FROM t"), S::Plan);
    assert_eq!(fails("SELECT value + 1 FROM t"), S::Overflow);
    // Null arguments are refused, not dereferenced.
    let mut error = ptr::null_mut();
    let status = unsafe { burrmill_verify(ptr::null(), ptr::null(), &mut error) };
    assert_eq!(status, S::InvalidArgument);
    assert_eq!(take(error), "engine is null");
    let status = unsafe { burrmill_sql(e, ptr::null(), ptr::null_mut(), ptr::null_mut()) };
    assert_eq!(status, S::InvalidArgument);
    unsafe {
        burrmill_close(e);
        burrmill_close(ptr::null_mut());
        burrmill_string_free(ptr::null_mut());
    }
}
