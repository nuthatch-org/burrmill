//! What the performance gate and the receipts decide (#661): the fixed queries, an answer's
//! checksum, the comparison with the committed baseline, and the statistics a receipt reports.
//! Measuring is the binary's (`main.rs`); nothing here starts a process.

use std::path::{Path, PathBuf};

use arrow::array::Array;
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use sha2::{Digest, Sha256};

/// How far instructions may rise over the baseline, in percent.
pub const INSTRUCTION_TOLERANCE_PERCENT: f64 = 3.0;

/// A fixed query: its id (the file stem) and its one statement.
#[derive(Debug, Clone)]
pub struct Query {
    pub id: String,
    pub sql: String,
}

/// Every `*.sql` directly in `dir`, by name.
pub fn queries(dir: &Path) -> anyhow::Result<Vec<Query>> {
    let mut out = Vec::new();
    for path in files(dir, "sql")? {
        let id = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        let sql = std::fs::read_to_string(&path)?
            .lines()
            .filter(|l| !l.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n");
        out.push(Query {
            id: id.to_string(),
            sql: sql.trim().trim_end_matches(';').to_string(),
        });
    }
    Ok(out)
}

fn files(dir: &Path, extension: &str) -> anyhow::Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(|e| anyhow::anyhow!("{}: {e}", dir.display()))? {
        let path = entry?.path();
        if path.extension().is_some_and(|x| x == extension) {
            out.push(path);
        }
    }
    out.sort();
    Ok(out)
}

/// The tables in a data directory: each `NAME.parquet` file, and each directory of them.
pub fn tables(data: &Path) -> anyhow::Result<Vec<(String, PathBuf)>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(data).map_err(|e| anyhow::anyhow!("{}: {e}", data.display()))? {
        let path = entry?.path();
        if path.is_dir() || path.extension().is_some_and(|x| x == "parquet") {
            let name = path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or_default();
            out.push((name.to_string(), path.clone()));
        }
    }
    out.sort();
    anyhow::ensure!(!out.is_empty(), "no Parquet tables in {}", data.display());
    Ok(out)
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// One hash over every input file's name and bytes: a baseline holds for these inputs only.
pub fn data_checksum(data: &Path) -> anyhow::Result<String> {
    let mut hash = Sha256::new();
    for (name, path) in tables(data)? {
        let parts = if path.is_dir() {
            files(&path, "parquet")?
        } else {
            vec![path]
        };
        for part in parts {
            let file = part.file_name().and_then(|n| n.to_str()).unwrap_or("");
            hash.update(format!(
                "{name}/{file}:{}\n",
                std::fs::metadata(&part)?.len()
            ));
            // In pieces: a child's peak RSS starts at its parent's, so the whole file must never
            // be held by the process that goes on to measure.
            let mut reader = std::fs::File::open(&part)?;
            let mut piece = vec![0; 1 << 16];
            loop {
                let n = std::io::Read::read(&mut reader, &mut piece)?;
                if n == 0 {
                    break;
                }
                hash.update(&piece[..n]);
            }
        }
    }
    Ok(hex(&hash.finalize()))
}

/// An answer's checksum, the same for two engines that hold the same values in the same order
/// whatever their Arrow types: column names are left out, a decimal's trailing zeros are dropped,
/// and a float is held to ten significant digits.
pub fn answer_checksum(batches: &[RecordBatch]) -> anyhow::Result<String> {
    let options = FormatOptions::default();
    let mut hash = Sha256::new();
    let mut rows = 0;
    for batch in batches {
        let columns = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            for (array, format) in batch.columns().iter().zip(&columns) {
                let cell = if array.is_null(row) {
                    "\\N".to_string()
                } else {
                    canonical(array.data_type(), format.value(row).to_string())?
                };
                hash.update((cell.len() as u64).to_le_bytes());
                hash.update(cell.as_bytes());
            }
            hash.update([b'\n']);
        }
        rows += batch.num_rows();
    }
    hash.update((rows as u64).to_le_bytes());
    Ok(hex(&hash.finalize()))
}

fn canonical(data_type: &DataType, text: String) -> anyhow::Result<String> {
    Ok(match data_type {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            format!("{:.9e}", text.parse::<f64>()?)
        }
        DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..)
            if text.contains('.') =>
        {
            text.trim_end_matches('0').trim_end_matches('.').to_string()
        }
        _ => text,
    })
}

/// What the gate measures of one query.
#[derive(Debug, Clone, PartialEq)]
pub struct Measured {
    pub instructions: u64,
    pub allocations: u64,
    pub answer: String,
}

/// Why `measured` fails the gate: a wrong answer, or a regression over `baseline`. Empty passes.
pub fn failures(measured: &Measured, baseline: Option<&Measured>, reference: &str) -> Vec<String> {
    let mut out = Vec::new();
    if measured.answer != reference {
        out.push(format!(
            "wrong answer: checksum {} is not the reference {reference}",
            measured.answer
        ));
    }
    let Some(base) = baseline else {
        out.push("no baseline".to_string());
        return out;
    };
    let limit = base.instructions as f64 * (1.0 + INSTRUCTION_TOLERANCE_PERCENT / 100.0);
    if measured.instructions as f64 > limit {
        out.push(format!(
            "instructions rose {:+.2}% ({} to {}), over {INSTRUCTION_TOLERANCE_PERCENT}%",
            percent(base.instructions, measured.instructions),
            base.instructions,
            measured.instructions
        ));
    }
    if measured.allocations > base.allocations {
        out.push(format!(
            "allocations rose from {} to {}",
            base.allocations, measured.allocations
        ));
    }
    out
}

pub fn percent(from: u64, to: u64) -> f64 {
    (to as f64 - from as f64) / from.max(1) as f64 * 100.0
}

pub fn median(values: &[f64]) -> f64 {
    quantile(values, 0.5)
}

/// Linear interpolation between the two nearest ranks.
fn quantile(values: &[f64], q: f64) -> f64 {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let at = (sorted.len().saturating_sub(1)) as f64 * q;
    let (low, high) = (at.floor() as usize, at.ceil() as usize);
    sorted[low] + (sorted[high] - sorted[low]) * (at - low as f64)
}

/// The runs Tukey's fences put outside the rest: run number (from 1), value and why.
pub fn outliers(values: &[f64]) -> Vec<(usize, f64, String)> {
    let (q1, q3) = (quantile(values, 0.25), quantile(values, 0.75));
    let (low, high) = (q1 - 1.5 * (q3 - q1), q3 + 1.5 * (q3 - q1));
    values
        .iter()
        .enumerate()
        .filter_map(|(i, &v)| {
            let why = if v > high {
                format!("above Q3 + 1.5 IQR = {high:.3} ms")
            } else if v < low {
                format!("below Q1 - 1.5 IQR = {low:.3} ms")
            } else {
                return None;
            };
            Some((i + 1, v, why))
        })
        .collect()
}
