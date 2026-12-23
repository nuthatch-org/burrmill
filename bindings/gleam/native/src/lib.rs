//! The NIF behind `burrmill.gleam`, a layer over the C ABI (`burrmill-c`).

// rustler's `inventory` names targets this toolchain's check-cfg does not list.
#![allow(unexpected_cfgs)]

use std::ffi::{CStr, CString, c_char};
use std::mem::MaybeUninit;
use std::ptr;
use std::sync::RwLock;

use arrow::array::{Array, RecordBatchReader, StringArray};
use arrow::ffi_stream::{ArrowArrayStreamReader, FFI_ArrowArrayStream};
use burrmill_c::{BurrmillEngine, BurrmillStatus};
use rustler::{Atom, NifRecord, NifTaggedEnum, Resource, ResourceArc};

#[derive(NifRecord)]
#[tag = "failure"]
struct Failure {
    status: i32,
    message: String,
}

#[derive(NifTaggedEnum)]
enum Cell {
    Null,
    Text(String),
}

#[derive(NifRecord)]
#[tag = "answer"]
struct Answer {
    columns: Vec<String>,
    rows: Vec<Vec<Cell>>,
}

/// The C handle, null once closed. `close` takes the write lock, so it waits for calls in flight.
struct Handle(RwLock<*mut BurrmillEngine>);

// SAFETY: the C ABI takes calls on a handle from any thread, and the lock keeps `close` alone.
unsafe impl Send for Handle {}
// SAFETY: as above.
unsafe impl Sync for Handle {}

#[rustler::resource_impl]
impl Resource for Handle {}

impl Drop for Handle {
    fn drop(&mut self) {
        let engine = *self.0.get_mut().unwrap_or_else(|e| e.into_inner());
        // SAFETY: the last reference, so no call is in flight; null is ignored.
        unsafe { burrmill_c::burrmill_close(engine) };
    }
}

fn invalid(message: impl ToString) -> Failure {
    Failure {
        status: BurrmillStatus::InvalidArgument as i32,
        message: message.to_string(),
    }
}

fn c(s: &str) -> Result<CString, Failure> {
    CString::new(s).map_err(invalid)
}

/// The string at `p`, released.
///
/// # Safety
/// `p` is null or a string the C ABI returned.
unsafe fn take(p: *mut c_char) -> String {
    if p.is_null() {
        return String::new();
    }
    // SAFETY: not null, and NUL-terminated.
    let s = unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned();
    // SAFETY: from the C ABI, released once.
    unsafe { burrmill_c::burrmill_string_free(p) };
    s
}

fn check(status: BurrmillStatus, error: *mut c_char) -> Result<(), Failure> {
    // SAFETY: the `error` a C ABI call wrote.
    let message = unsafe { take(error) };
    match status {
        BurrmillStatus::Ok => Ok(()),
        status => Err(Failure {
            status: status as i32,
            message,
        }),
    }
}

/// `f` on a thread with the stack planning expects: a dirty scheduler's is a few hundred KiB, and
/// overflowing it would take the whole VM down.
fn on_stack<T: Send>(f: impl FnOnce() -> Result<T, Failure> + Send) -> Result<T, Failure> {
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(8 << 20)
            .spawn_scoped(scope, f)
            .map_err(invalid)?
            .join()
            .unwrap_or_else(|_| {
                Err(Failure {
                    status: BurrmillStatus::Internal as i32,
                    message: "a panic".into(),
                })
            })
    })
}

/// `f` on the open engine, on its own stack.
fn with<T: Send>(
    handle: &Handle,
    f: impl FnOnce(*const BurrmillEngine) -> Result<T, Failure> + Send,
) -> Result<T, Failure> {
    let engine = handle.0.read().unwrap_or_else(|e| e.into_inner());
    if engine.is_null() {
        return Err(invalid("the engine is closed"));
    }
    let address = *engine as usize;
    on_stack(move || f(address as *const BurrmillEngine))
}

fn open_engine(path: &str, table: Option<&str>) -> Result<ResourceArc<Handle>, Failure> {
    let (path, table) = (c(path)?, table.map(c).transpose()?);
    let address = on_stack(move || {
        let (mut engine, mut error) = (ptr::null_mut(), ptr::null_mut());
        let table = table.as_ref().map_or(ptr::null(), |t| t.as_ptr());
        // SAFETY: NUL-terminated strings and writable outputs.
        let status =
            unsafe { burrmill_c::burrmill_open(path.as_ptr(), table, &mut engine, &mut error) };
        check(status, error)?;
        Ok(engine as usize)
    })?;
    Ok(ResourceArc::new(Handle(RwLock::new(address as *mut _))))
}

#[rustler::nif(schedule = "DirtyIo")]
fn open(path: &str) -> Result<ResourceArc<Handle>, Failure> {
    open_engine(path, None)
}

#[rustler::nif(schedule = "DirtyIo")]
fn open_table(path: &str, table: &str) -> Result<ResourceArc<Handle>, Failure> {
    open_engine(path, Some(table))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn sql(handle: ResourceArc<Handle>, statement: &str) -> Result<Answer, Failure> {
    let statement = c(statement)?;
    with(&handle, move |engine| {
        let mut stream = MaybeUninit::<FFI_ArrowArrayStream>::uninit();
        let mut error = ptr::null_mut();
        // SAFETY: a live handle, a NUL-terminated string and writable outputs.
        let status = unsafe {
            burrmill_c::burrmill_sql_text(
                engine,
                statement.as_ptr(),
                stream.as_mut_ptr(),
                &mut error,
            )
        };
        check(status, error)?;
        // SAFETY: written, since the call was Ok.
        let reader =
            ArrowArrayStreamReader::try_new(unsafe { stream.assume_init() }).map_err(invalid)?;
        let columns = reader
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let mut rows = Vec::new();
        for batch in reader {
            let batch = batch.map_err(invalid)?;
            let texts = batch
                .columns()
                .iter()
                .map(|c| c.as_any().downcast_ref::<StringArray>())
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| invalid("a column is not text"))?;
            rows.extend((0..batch.num_rows()).map(|row| {
                texts
                    .iter()
                    .map(|c| match c.is_null(row) {
                        true => Cell::Null,
                        false => Cell::Text(c.value(row).to_string()),
                    })
                    .collect()
            }));
        }
        Ok(Answer { columns, rows })
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn receipt(handle: ResourceArc<Handle>, statement: &str) -> Result<String, Failure> {
    let statement = c(statement)?;
    with(&handle, move |engine| {
        let (mut receipt, mut error) = (ptr::null_mut(), ptr::null_mut());
        // SAFETY: a live handle, a NUL-terminated string and writable outputs.
        let status = unsafe {
            burrmill_c::burrmill_receipt(
                engine,
                statement.as_ptr(),
                ptr::null_mut(),
                &mut receipt,
                &mut error,
            )
        };
        check(status, error)?;
        // SAFETY: the receipt the call wrote.
        Ok(unsafe { take(receipt) })
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn verify(handle: ResourceArc<Handle>, receipt: &str) -> Result<Atom, Failure> {
    let receipt = c(receipt)?;
    with(&handle, move |engine| {
        let mut error = ptr::null_mut();
        // SAFETY: a live handle, a NUL-terminated string and a writable output.
        let status = unsafe { burrmill_c::burrmill_verify(engine, receipt.as_ptr(), &mut error) };
        check(status, error)?;
        Ok(rustler::types::atom::nil())
    })
}

#[rustler::nif(schedule = "DirtyIo")]
fn close(handle: ResourceArc<Handle>) -> Atom {
    let mut engine = handle.0.write().unwrap_or_else(|e| e.into_inner());
    // SAFETY: the write lock: no call is in flight, and null is left behind.
    unsafe { burrmill_c::burrmill_close(*engine) };
    *engine = ptr::null_mut();
    rustler::types::atom::nil()
}

rustler::init!("burrmill_ffi");
