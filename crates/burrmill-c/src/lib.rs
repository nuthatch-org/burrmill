//! The C ABI of burrmill (#393): open, sql, receipt, verify and close, with results in Arrow's
//! C Stream interface. `include/burrmill.h` is generated from this file by `yatr run c-header`.
//!
//! Every function catches a panic at the boundary and reports it as
//! [`BurrmillStatus::Internal`]. A failed call leaves its outputs untouched, except `error`,
//! which receives a message to release with [`burrmill_string_free`].

use std::ffi::{CStr, CString, c_char};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::ptr;
use std::sync::{Arc, RwLock};

use arrow::array::{Array, ArrayRef, RecordBatch, RecordBatchIterator, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::ffi_stream::FFI_ArrowArrayStream;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use burrmill::{Budget, BurrmillError, Engine, Receipt};

/// What a call came to. Every value but `Ok` sets `error`.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BurrmillStatus {
    Ok = 0,
    /// A null pointer where one is not allowed, or a string that is not UTF-8.
    InvalidArgument = 1,
    NotAllowed = 2,
    /// Exact arithmetic left its type; no wrapped number is returned.
    Overflow = 3,
    Timeout = 4,
    Cancelled = 5,
    Seam = 6,
    LimitExceeded = 7,
    Plan = 8,
    Substrate = 9,
    Parse = 10,
    NoSegments = 11,
    Config = 12,
    /// A panic, or a fault in the engine.
    Internal = 13,
    /// A receipt that is not one, or that does not reproduce.
    Unverified = 14,
}

/// One open engine. Calls on it may come from any thread; `burrmill_receipt` and
/// `burrmill_verify` run alone, the others run side by side.
pub struct BurrmillEngine {
    /// Written only to hold deterministic mode on while a receipt is made.
    engine: RwLock<Engine>,
}

type Failure = (BurrmillStatus, String);

fn failure(e: BurrmillError) -> Failure {
    use BurrmillStatus as S;
    let status = match &e {
        BurrmillError::NotAllowed(_) => S::NotAllowed,
        BurrmillError::Overflow(_) => S::Overflow,
        BurrmillError::Timeout => S::Timeout,
        BurrmillError::Cancelled => S::Cancelled,
        BurrmillError::Seam(_) => S::Seam,
        BurrmillError::LimitExceeded(_) => S::LimitExceeded,
        BurrmillError::Plan(_) => S::Plan,
        BurrmillError::Substrate(_) => S::Substrate,
        BurrmillError::Parse(_) => S::Parse,
        BurrmillError::NoSegments(_) => S::NoSegments,
        BurrmillError::Config(_) => S::Config,
        BurrmillError::Unverified(_) => S::Unverified,
        _ => S::Internal,
    };
    (status, e.to_string())
}

fn arrow_failure(e: ArrowError) -> Failure {
    (BurrmillStatus::Substrate, e.to_string())
}

/// `s` as a C string the caller owns. A NUL inside it would cut it short, so it is replaced.
fn owned(s: String) -> *mut c_char {
    CString::new(s.replace('\0', "\u{fffd}"))
        .expect("no NUL is left")
        .into_raw()
}

/// `f`, with its failure or panic written to `error`.
///
/// # Safety
/// `error` is null or valid for a write.
unsafe fn guard(
    error: *mut *mut c_char,
    f: impl FnOnce() -> Result<(), Failure>,
) -> BurrmillStatus {
    if !error.is_null() {
        // SAFETY: not null, and valid for a write by this function's contract.
        unsafe { error.write(ptr::null_mut()) };
    }
    let (status, message) = match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(())) => return BurrmillStatus::Ok,
        Ok(Err(e)) => e,
        Err(panic) => {
            let m = panic
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "a panic".to_string());
            (BurrmillStatus::Internal, format!("internal error: {m}"))
        }
    };
    if !error.is_null() {
        // SAFETY: as above.
        unsafe { error.write(owned(message)) };
    }
    status
}

fn invalid(what: &str) -> Failure {
    (BurrmillStatus::InvalidArgument, what.to_string())
}

/// # Safety
/// `p` is null or a NUL-terminated string that outlives the result.
unsafe fn text<'a>(p: *const c_char, what: &str) -> Result<&'a str, Failure> {
    if p.is_null() {
        return Err(invalid(&format!("{what} is null")));
    }
    // SAFETY: not null, and NUL-terminated by this function's contract.
    unsafe { CStr::from_ptr(p) }
        .to_str()
        .map_err(|_| invalid(&format!("{what} is not UTF-8")))
}

/// # Safety
/// `engine` is null or a handle from `burrmill_open` not yet closed.
unsafe fn handle<'a>(engine: *const BurrmillEngine) -> Result<&'a BurrmillEngine, Failure> {
    // SAFETY: null or live by this function's contract.
    unsafe { engine.as_ref() }.ok_or_else(|| invalid("engine is null"))
}

/// Opens an engine on `path` and writes its handle to `out`.
///
/// With `table` null, `path` is a nest root (`segments/` and an optional `schema.json`).
/// Otherwise `path` is a Parquet file or a directory of them, registered as `table`.
/// The engine holds each statement to 4 GiB and at most 8 threads.
///
/// # Safety
/// `path` and a non-null `table` are NUL-terminated strings; `out` is valid for a write; `error`
/// is null or valid for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn burrmill_open(
    path: *const c_char,
    table: *const c_char,
    out: *mut *mut BurrmillEngine,
    error: *mut *mut c_char,
) -> BurrmillStatus {
    // SAFETY: the caller's contract, passed on.
    unsafe {
        guard(error, || {
            let path = Path::new(text(path, "path")?);
            if out.is_null() {
                return Err(invalid("out is null"));
            }
            let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
            let builder = Engine::builder().budget(Budget {
                memory_bytes: 4 << 30,
                threads: cores.min(8),
                spill: None,
            });
            let builder = if table.is_null() {
                builder.nest(path)
            } else {
                builder.parquet(path, text(table, "table")?)
            };
            let engine = RwLock::new(builder.open().map_err(failure)?);
            out.write(Box::into_raw(Box::new(BurrmillEngine { engine })));
            Ok(())
        })
    }
}

/// The statement's batches, and the schema they or an empty answer have.
fn run(engine: &Engine, sql: &str) -> Result<(SchemaRef, Vec<RecordBatch>), Failure> {
    let batches = engine.sql(sql).map_err(failure)?;
    let schema = match batches.first() {
        Some(b) => b.schema(),
        None => engine.result_schema(sql).map_err(failure)?,
    };
    Ok((schema, batches))
}

fn stream(schema: SchemaRef, batches: Vec<RecordBatch>) -> FFI_ArrowArrayStream {
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    FFI_ArrowArrayStream::new(Box::new(reader))
}

/// # Safety
/// As `burrmill_sql`.
unsafe fn query(
    engine: *const BurrmillEngine,
    sql: *const c_char,
    out: *mut FFI_ArrowArrayStream,
    error: *mut *mut c_char,
    as_text: bool,
) -> BurrmillStatus {
    // SAFETY: the caller's contract, passed on.
    unsafe {
        guard(error, || {
            let handle = handle(engine)?;
            let sql = text(sql, "sql")?;
            if out.is_null() {
                return Err(invalid("out is null"));
            }
            let engine = handle.engine.read().unwrap_or_else(|e| e.into_inner());
            let (mut schema, mut batches) = run(&engine, sql)?;
            if as_text {
                (schema, batches) = to_text(&schema, &batches).map_err(arrow_failure)?;
            }
            // `out` is uninitialised memory to us: nothing in it is dropped.
            out.write(stream(schema, batches));
            Ok(())
        })
    }
}

/// Runs `sql` and writes its answer to `out` as an Arrow C stream, which the caller releases.
///
/// # Safety
/// `engine` is a live handle; `sql` is a NUL-terminated string; `out` is valid for a write and
/// holds no live stream; `error` is null or valid for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn burrmill_sql(
    engine: *const BurrmillEngine,
    sql: *const c_char,
    out: *mut FFI_ArrowArrayStream,
    error: *mut *mut c_char,
) -> BurrmillStatus {
    // SAFETY: the caller's contract, passed on.
    unsafe { query(engine, sql, out, error, false) }
}

/// As `burrmill_sql`, with every column as UTF-8 (Arrow format `u`): each value as Arrow prints
/// it, exact for integers and decimals of any width, and NULL as null. For a binding that reads
/// one column type rather than all of them.
///
/// # Safety
/// As `burrmill_sql`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn burrmill_sql_text(
    engine: *const BurrmillEngine,
    sql: *const c_char,
    out: *mut FFI_ArrowArrayStream,
    error: *mut *mut c_char,
) -> BurrmillStatus {
    // SAFETY: the caller's contract, passed on.
    unsafe { query(engine, sql, out, error, true) }
}

fn to_text(
    schema: &Schema,
    batches: &[RecordBatch],
) -> Result<(SchemaRef, Vec<RecordBatch>), ArrowError> {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| Field::new(f.name(), DataType::Utf8, true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let options = FormatOptions::default();
    let batches = batches
        .iter()
        .map(|batch| {
            let columns = batch
                .columns()
                .iter()
                .map(|column| {
                    let formatter = ArrayFormatter::try_new(column.as_ref(), &options)?;
                    let nulls = column.logical_nulls();
                    let mut out = StringBuilder::new();
                    for row in 0..column.len() {
                        if nulls.as_ref().is_some_and(|n| n.is_null(row)) {
                            out.append_null();
                        } else {
                            out.append_value(formatter.value(row).try_to_string()?);
                        }
                    }
                    Ok(Arc::new(out.finish()) as ArrayRef)
                })
                .collect::<Result<Vec<_>, ArrowError>>()?;
            RecordBatch::try_new(schema.clone(), columns)
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((schema, batches))
}

/// `f` on the engine with deterministic mode on and strict decimals as `strict` says, both put
/// back afterwards, a panic included.
fn deterministic<T>(
    handle: &BurrmillEngine,
    strict: bool,
    f: impl FnOnce(&Engine) -> Result<T, Failure>,
) -> Result<T, Failure> {
    struct Restore<'a>(&'a Engine);
    impl Drop for Restore<'_> {
        fn drop(&mut self) {
            self.0.set_deterministic(false);
            self.0.set_strict_decimals(false);
        }
    }
    let engine = handle.engine.write().unwrap_or_else(|e| e.into_inner());
    let restore = Restore(&engine);
    restore.0.set_deterministic(true);
    restore.0.set_strict_decimals(strict);
    f(restore.0)
}

/// Runs `sql` in deterministic mode and writes its receipt, one line of JSON to release with
/// `burrmill_string_free`, to `receipt`. The answer goes to `out` as in `burrmill_sql`, unless
/// `out` is null. Every input file is read whole to hash it.
///
/// # Safety
/// As `burrmill_sql`, except that `out` may be null; `receipt` is valid for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn burrmill_receipt(
    engine: *const BurrmillEngine,
    sql: *const c_char,
    out: *mut FFI_ArrowArrayStream,
    receipt: *mut *mut c_char,
    error: *mut *mut c_char,
) -> BurrmillStatus {
    // SAFETY: the caller's contract, passed on.
    unsafe {
        guard(error, || {
            let handle = handle(engine)?;
            let sql = text(sql, "sql")?;
            if receipt.is_null() {
                return Err(invalid("receipt is null"));
            }
            let (batches, made) =
                deterministic(handle, false, |e| e.sql_receipt(sql).map_err(failure))?;
            if !out.is_null()
                && let Some(first) = batches.first()
            {
                out.write(stream(first.schema(), batches));
            }
            receipt.write(owned(made.to_json()));
            Ok(())
        })
    }
}

/// Whether this engine and its inputs reproduce `receipt`: `Ok`, or `Unverified` with the first
/// field that differs.
///
/// # Safety
/// `engine` is a live handle; `receipt` is a NUL-terminated string; `error` is null or valid for a
/// write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn burrmill_verify(
    engine: *const BurrmillEngine,
    receipt: *const c_char,
    error: *mut *mut c_char,
) -> BurrmillStatus {
    // SAFETY: the caller's contract, passed on.
    unsafe {
        guard(error, || {
            let handle = handle(engine)?;
            let receipt = Receipt::parse(text(receipt, "receipt")?.trim()).map_err(failure)?;
            deterministic(handle, receipt.strict_decimals, |e| {
                e.verify_receipt(&receipt).map_err(failure)
            })
        })
    }
}

/// Closes `engine`. Null is ignored. No other call may be in flight on it, and it is not to be
/// used again. Streams already written stay valid.
///
/// # Safety
/// `engine` is null or a handle from `burrmill_open` not yet closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn burrmill_close(engine: *mut BurrmillEngine) {
    if !engine.is_null() {
        // SAFETY: from `Box::into_raw` in `burrmill_open`, and closed once by contract.
        let engine = unsafe { Box::from_raw(engine) };
        let _ = catch_unwind(AssertUnwindSafe(|| drop(engine)));
    }
}

/// Releases an `error` or `receipt` string. Null is ignored.
///
/// # Safety
/// `s` is null or a string this library returned, not yet released.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn burrmill_string_free(s: *mut c_char) {
    if !s.is_null() {
        // SAFETY: from `CString::into_raw` in `owned`, and freed once by contract.
        drop(unsafe { CString::from_raw(s) });
    }
}
