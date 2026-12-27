//! TPC-H Q6 over raw columnar arrays decoded from Parquet, through the kernel wrapper in
//! `burrmill::blood_kernels`. Without `--features blood-kernels` the pure-Rust implementation
//! runs; with it, the Blood static library does. Same decode, same harness, whole process per run.
//!
//! cargo run --release -p burrmill --example blood-q6 -- [--threads N] [--timing] PATH...
//!
//! Prints the unscaled DECIMAL(38,4) revenue on one line, or `\N` when no row passes. With
//! `--timing`, prints `backend=... threads=... rows=... kernel_ms=...` to stderr.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

use arrow::array::{Array, ArrayRef, Date32Array, Decimal128Array};
use arrow::datatypes::DataType;
use burrmill::blood_kernels::{q6_revenue, KernelError, Q6Columns, Q6Revenue, KERNEL_BACKEND};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use rayon::prelude::*;

const MAX_DEC38: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;
const COLUMNS: [&str; 4] = [
    "l_shipdate",
    "l_discount",
    "l_quantity",
    "l_extendedprice",
];

struct Args {
    threads: usize,
    timing: bool,
    paths: Vec<PathBuf>,
}

fn parse_args() -> Result<Args, String> {
    let mut threads = 1usize;
    let mut timing = false;
    let mut paths = Vec::new();
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--threads" => {
                let value = it.next().ok_or("--threads needs a number")?;
                threads = value
                    .parse()
                    .map_err(|_| format!("bad thread count: {value}"))?;
                if threads == 0 {
                    return Err("--threads must be at least 1".into());
                }
            }
            "--timing" => timing = true,
            "-h" | "--help" => {
                return Err(
                    "usage: blood-q6 [--threads N] [--timing] PATH...".into(),
                );
            }
            other if other.starts_with("--") => return Err(format!("unknown option: {other}")),
            other => paths.push(PathBuf::from(other)),
        }
    }
    if paths.is_empty() {
        return Err("usage: blood-q6 [--threads N] [--timing] PATH...".into());
    }
    Ok(Args {
        threads,
        timing,
        paths,
    })
}

fn collect_parquet(path: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    if path.is_dir() {
        let mut entries: Vec<_> = std::fs::read_dir(path)
            .map_err(|e| format!("{}: {e}", path.display()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("{}: {e}", path.display()))?;
        entries.sort_by_key(|e| e.path());
        for entry in entries {
            let p = entry.path();
            if p.is_dir() {
                collect_parquet(&p, out)?;
            } else if p.extension().is_some_and(|e| e == "parquet") {
                out.push(p);
            }
        }
    } else if path.is_file() {
        out.push(path.to_path_buf());
    } else {
        return Err(format!("{}: no such file or directory", path.display()));
    }
    Ok(())
}

fn as_date32<'a>(array: &'a ArrayRef, name: &str) -> Result<&'a Date32Array, String> {
    array
        .as_any()
        .downcast_ref::<Date32Array>()
        .ok_or_else(|| format!("{name}: expected Date32, got {:?}", array.data_type()))
}

fn decimal_values(array: &ArrayRef, name: &str) -> Result<Vec<i64>, String> {
    let (precision, scale) = match array.data_type() {
        DataType::Decimal128(p, s) => (*p, *s),
        other => {
            return Err(format!(
                "{name}: expected Decimal128(15,2), got {other:?}"
            ))
        }
    };
    if (precision, scale) != (15, 2) {
        return Err(format!(
            "{name}: expected Decimal128(15,2), got Decimal128({precision},{scale})"
        ));
    }
    let a = array
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .ok_or_else(|| format!("{name}: not a Decimal128Array"))?;
    let mut out = Vec::with_capacity(a.len());
    for v in a.values().iter() {
        out.push(
            i64::try_from(*v).map_err(|_| format!("{name}: decimal value {v} does not fit i64"))?,
        );
    }
    Ok(out)
}

fn date_values_owned(array: &Date32Array) -> Vec<i32> {
    (0..array.len()).map(|i| array.value(i)).collect()
}

fn validity_of(array: &dyn Array) -> Option<Vec<u8>> {
    let nulls = array.nulls()?;
    let n = array.len();
    let mut bytes = vec![0u8; n.div_ceil(8)];
    for i in 0..n {
        if nulls.is_valid(i) {
            bytes[i >> 3] |= 1 << (i & 7);
        }
    }
    Some(bytes)
}

fn merge(total: &mut Q6Revenue, part: Q6Revenue) -> Result<(), String> {
    let sum = total
        .sum
        .checked_add(part.sum)
        .ok_or("overflow in DECIMAL(38,4) sum")?;
    if sum.abs() > MAX_DEC38 {
        return Err("overflow in DECIMAL(38,4) sum".into());
    }
    total.sum = sum;
    total.rows = total
        .rows
        .checked_add(part.rows)
        .ok_or("row count overflow")?;
    Ok(())
}

fn process_file(path: &Path) -> Result<(Q6Revenue, u128), String> {
    let file = File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    let schema = builder.parquet_schema();
    let mut roots = Vec::with_capacity(COLUMNS.len());
    for name in COLUMNS {
        let idx = (0..schema.num_columns())
            .find(|&i| schema.column(i).name() == name)
            .ok_or_else(|| format!("{}: missing column {name}", path.display()))?;
        roots.push(idx);
    }
    let mask = ProjectionMask::roots(schema, roots);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(8192)
        .build()
        .map_err(|e| format!("{}: {e}", path.display()))?;
    let mut total = Q6Revenue { sum: 0, rows: 0 };
    let mut kernel_ns = 0u128;
    for batch in reader {
        let batch = batch.map_err(|e| format!("{}: {e}", path.display()))?;
        let ship_arr = batch
            .column_by_name("l_shipdate")
            .ok_or("missing l_shipdate in batch")?;
        let disc_arr = batch
            .column_by_name("l_discount")
            .ok_or("missing l_discount in batch")?;
        let qty_arr = batch
            .column_by_name("l_quantity")
            .ok_or("missing l_quantity in batch")?;
        let price_arr = batch
            .column_by_name("l_extendedprice")
            .ok_or("missing l_extendedprice in batch")?;
        let ship = as_date32(ship_arr, "l_shipdate")?;
        let discount = decimal_values(disc_arr, "l_discount")?;
        let quantity = decimal_values(qty_arr, "l_quantity")?;
        let price = decimal_values(price_arr, "l_extendedprice")?;
        let ship_vec;
        let ship_slice: &[i32] = if ship.offset() == 0 {
            &ship.values()[..]
        } else {
            ship_vec = date_values_owned(ship);
            &ship_vec
        };
        let ship_valid = validity_of(ship);
        let discount_valid = validity_of(disc_arr.as_ref());
        let quantity_valid = validity_of(qty_arr.as_ref());
        let price_valid = validity_of(price_arr.as_ref());
        let cols = Q6Columns {
            ship_dates: ship_slice,
            ship_valid: ship_valid.as_deref(),
            discounts: &discount,
            discount_valid: discount_valid.as_deref(),
            quantities: &quantity,
            quantity_valid: quantity_valid.as_deref(),
            prices: &price,
            price_valid: price_valid.as_deref(),
        };
        let start = Instant::now();
        let got = q6_revenue(&cols).map_err(|e| match e {
            KernelError::MultiplyOverflow | KernelError::SumOverflow => e.to_string(),
            other => format!("{}: {other}", path.display()),
        })?;
        kernel_ns += start.elapsed().as_nanos();
        merge(&mut total, got)?;
    }
    Ok((total, kernel_ns))
}

fn run() -> Result<ExitCode, String> {
    let args = parse_args()?;
    let mut files = Vec::new();
    for path in &args.paths {
        collect_parquet(path, &mut files)?;
    }
    if files.is_empty() {
        return Err("no .parquet files found".into());
    }
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(args.threads)
        .build()
        .map_err(|e| format!("thread pool: {e}"))?;
    let results: Vec<Result<(Q6Revenue, u128), String>> =
        pool.install(|| files.par_iter().map(|p| process_file(p)).collect());
    let mut total = Q6Revenue { sum: 0, rows: 0 };
    let mut kernel_ns = 0u128;
    for result in results {
        let (part, ns) = result?;
        merge(&mut total, part)?;
        kernel_ns += ns;
    }
    if total.rows == 0 {
        println!("\\N");
    } else {
        println!("{}", total.sum);
    }
    if args.timing {
        eprintln!(
            "backend={} threads={} files={} rows={} kernel_ms={:.3}",
            KERNEL_BACKEND,
            args.threads,
            files.len(),
            total.rows,
            kernel_ns as f64 / 1_000_000.0
        );
    }
    Ok(ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => code,
        Err(e) => {
            eprintln!("blood-q6: {e}");
            ExitCode::from(2)
        }
    }
}
