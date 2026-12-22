//! `burrmill-ingest`: untrusted CSV, Parquet with the `parquet` feature and JSON with `json`, in;
//! Arrow out, under counted budgets.
//!
//! The browser tab's reader (`docs/browser.md`). The engine is not a dependency; `burrmill-wasm`
//! joins the two for the browser tab. XLSX is not read (#254). The report
//! describes the file and does not contain cell values; [`Table::preview`] is how a local UI reads
//! rows.

mod budget;
mod csv;
mod encoding;
mod error;
mod infer;
#[cfg(feature = "json")]
mod json;
#[cfg(feature = "parquet")]
mod pages;
#[cfg(feature = "parquet")]
mod parquet;
mod report;
mod sniff;
mod source;

// Arrow's ahash pulls getrandom 0.2 and chrono pulls 0.3. Both refuse to compile
// for wasm32-unknown-unknown until the JS backend is selected on the direct edge.
#[cfg(target_arch = "wasm32")]
use getrandom as _;
#[cfg(target_arch = "wasm32")]
use getrandom02 as _;

use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Int64Type, TimeUnit, TimestampMicrosecondType,
};
use arrow::util::display::array_value_to_string;

pub use budget::{Budget, BudgetUse};
pub use error::{BudgetBreach, IngestError, Result};
pub use report::{ColumnReport, Format, InferredType, IngestReport, Issue, MAX_ISSUES, RowIssue};
pub use sniff::{Dialect, EncodingKind, Locale};
pub use source::{ByteSource, ReadSource, SliceSource};

/// What the caller claims the bytes are. [`FormatHint::Sniff`] opens Parquet by its magic, where
/// the `parquet` feature is on, and refuses it, zip and gzip otherwise rather than parse them as
/// text. With the `json` feature it reads text that opens with `{` or `[` as JSON, and as CSV after
/// all where that is not what it turns out to be. [`FormatHint::Csv`] parses anyway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FormatHint {
    Sniff,
    Csv,
    Parquet,
    Json,
}

/// Local table. `Debug` prints the report only, so logging a table cannot leak a cell.
pub struct Table {
    batches: Vec<RecordBatch>,
    report: IngestReport,
}

impl Table {
    pub fn report(&self) -> &IngestReport {
        &self.report
    }

    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }

    /// Up to `n` data rows, for a local UI. This is the call that returns values.
    pub fn preview(&self, n: usize) -> Vec<Vec<Option<String>>> {
        let mut out = Vec::new();
        for batch in &self.batches {
            for row in 0..batch.num_rows() {
                if out.len() == n {
                    return out;
                }
                let mut cells = Vec::with_capacity(batch.num_columns());
                for col in batch.columns() {
                    cells.push(cell_string(col, row));
                }
                out.push(cells);
            }
        }
        out
    }
}

impl fmt::Debug for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Table")
            .field("rows", &self.report.rows)
            .field("columns", &self.report.columns.len())
            .field("report", &self.report)
            .finish()
    }
}

/// Whether a CSV's first row is its header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Header {
    /// Read the file and decide (the default).
    #[default]
    Auto,
    /// The first row is the header.
    Yes,
    /// The first row is data; columns are `column_1`, `column_2`, ...
    No,
}

pub fn ingest_bytes(data: &[u8], hint: FormatHint, budget: &Budget) -> Result<Table> {
    ingest_parallel(data, hint, budget, 1)
}

/// [`ingest_bytes`] on up to `threads` threads, for CSV and JSON; the table, its report and any
/// refusal are the same at every thread count. More than one thread is not for wasm32.
pub fn ingest_parallel(
    data: &[u8],
    hint: FormatHint,
    budget: &Budget,
    threads: usize,
) -> Result<Table> {
    ingest_parallel_with(data, hint, budget, threads, Header::Auto)
}

/// [`ingest_parallel`] with `header` said for a CSV; JSON has no header and ignores it.
pub fn ingest_parallel_with(
    data: &[u8],
    hint: FormatHint,
    budget: &Budget,
    threads: usize,
    header: Header,
) -> Result<Table> {
    budget.charge("max_bytes", budget.max_bytes, data.len() as u64)?;
    read(
        std::borrow::Cow::Borrowed(data),
        hint,
        budget,
        threads,
        header,
        None,
    )
}

/// [`ingest_parallel_with`] for a caller that will read only the columns in `wanted`, named as the
/// header row names them (ignoring case). A CSV with a header and rows over several chunks is read
/// so: every row is still scanned to its end, so a ragged row or an unclosed quote is found as it
/// is, but a cell of any other column is not typed or built, and the table has that column as
/// nulls of type `Null`. The columns read are typed as they are by [`ingest_parallel_with`]. A
/// file that does not read so, and JSON and Parquet, are read whole.
pub fn ingest_projected(
    data: &[u8],
    hint: FormatHint,
    budget: &Budget,
    threads: usize,
    header: Header,
    wanted: &[String],
) -> Result<Table> {
    budget.charge("max_bytes", budget.max_bytes, data.len() as u64)?;
    read(
        std::borrow::Cow::Borrowed(data),
        hint,
        budget,
        threads,
        header,
        Some(wanted),
    )
}

pub fn ingest(source: &mut dyn ByteSource, hint: FormatHint, budget: &Budget) -> Result<Table> {
    if let Some(hint_len) = source.len_hint() {
        budget.charge("max_bytes", budget.max_bytes, hint_len)?;
    }
    let mut raw = Vec::new();
    while let Some(chunk) = source.next_chunk()? {
        let at = raw.len() as u64 + chunk.len() as u64;
        budget.charge("max_bytes", budget.max_bytes, at)?;
        raw.extend_from_slice(&chunk);
    }
    read(
        std::borrow::Cow::Owned(raw),
        hint,
        budget,
        1,
        Header::Auto,
        None,
    )
}

fn read(
    raw: std::borrow::Cow<'_, [u8]>,
    hint: FormatHint,
    budget: &Budget,
    threads: usize,
    header: Header,
    wanted: Option<&[String]>,
) -> Result<Table> {
    // `Instant` panics on wasm32-unknown-unknown. A caller who set a clock budget
    // gets a budget error rather than a trap.
    #[cfg(target_arch = "wasm32")]
    if let Some(limit) = budget.max_millis {
        return Err(budget.breach("clock", limit, 0));
    }

    #[cfg(not(target_arch = "wasm32"))]
    let started = std::time::Instant::now();
    #[cfg(not(target_arch = "wasm32"))]
    let check_clock = |budget: &Budget| -> Result<()> {
        if let Some(limit) = budget.max_millis {
            let at = started.elapsed().as_millis() as u64;
            budget.charge("max_millis", limit, at)?;
        }
        Ok(())
    };
    #[cfg(target_arch = "wasm32")]
    let check_clock = |_budget: &Budget| -> Result<()> { Ok(()) };

    budget.charge(
        "max_memory_bytes",
        budget.max_memory_bytes,
        raw.len() as u64,
    )?;

    let parquet = match hint {
        FormatHint::Parquet => true,
        FormatHint::Sniff => raw.starts_with(b"PAR1"),
        FormatHint::Csv | FormatHint::Json => false,
    };
    if parquet {
        #[cfg(feature = "parquet")]
        {
            let (batches, report) = parquet::read(raw.into_owned(), budget, &check_clock)?;
            return Ok(Table { batches, report });
        }
        #[cfg(not(feature = "parquet"))]
        return Err(IngestError::Unsupported { format: "parquet" });
    }
    if hint == FormatHint::Sniff
        && let Some(format) = sniff::refused_magic(&raw)
    {
        return Err(IngestError::Unsupported { format });
    }

    let sample_end = (budget.sniff_bytes as usize).min(raw.len());
    let encoding = sniff::sniff_encoding(&raw[..sample_end]);
    let text = sniff::decode_borrowed(&raw, encoding);
    let bytes_read = raw.len() as u64;
    budget.charge(
        "max_memory_bytes",
        budget.max_memory_bytes,
        text.len() as u64,
    )?;

    #[cfg(feature = "json")]
    {
        let sniffed = hint == FormatHint::Sniff && json::looks_like(&text);
        if hint == FormatHint::Json || sniffed {
            let clock = || check_clock(budget);
            let read = json::read(
                &text,
                encoding,
                budget,
                text.len() as u64,
                bytes_read,
                threads,
                &clock,
            );
            match read {
                Ok((batches, report)) => return Ok(Table { batches, report }),
                // A sniffed `{` or `[` that opened a CSV cell and not a document.
                Err(IngestError::Invalid { .. } | IngestError::Syntax { .. }) if sniffed => {}
                Err(e) => return Err(e),
            }
        }
    }
    #[cfg(not(feature = "json"))]
    if hint == FormatHint::Json {
        return Err(IngestError::Unsupported { format: "json" });
    }
    let dialect = sniff::sniff_dialect(&text, encoding);
    let (batches, report) = csv::read(
        &text,
        dialect,
        header,
        budget,
        text.len() as u64,
        bytes_read,
        threads,
        wanted,
        &|| check_clock(budget),
    )?;
    Ok(Table { batches, report })
}

fn cell_string(col: &Arc<dyn Array>, row: usize) -> Option<String> {
    if col.is_null(row) {
        return None;
    }
    Some(match col.data_type() {
        DataType::Int64 => col.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Boolean => col.as_boolean().value(row).to_string(),
        DataType::Utf8 => col.as_string::<i32>().value(row).to_string(),
        DataType::Date32 => format_date(col.as_primitive::<Date32Type>().value(row)),
        DataType::Decimal128(_, scale) => {
            format_decimal(col.as_primitive::<Decimal128Type>().value(row), *scale)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => col
            .as_primitive::<TimestampMicrosecondType>()
            .value(row)
            .to_string(),
        DataType::Float32 | DataType::Float64 => {
            array_value_to_string(col, row).unwrap_or_default()
        }
        other => format!("{other:?}"),
    })
}

fn format_decimal(unscaled: i128, scale: i8) -> String {
    let neg = unscaled < 0;
    let digits = unscaled.unsigned_abs().to_string();
    let body = if scale < 0 && unscaled != 0 {
        format!("{digits}{}", "0".repeat(usize::from(scale.unsigned_abs())))
    } else if scale <= 0 {
        digits
    } else {
        let scale = scale as usize;
        if digits.len() <= scale {
            format!("0.{}{digits}", "0".repeat(scale - digits.len()))
        } else {
            let split = digits.len() - scale;
            format!("{}.{}", &digits[..split], &digits[split..])
        }
    };
    if neg { format!("-{body}") } else { body }
}

fn format_date(days: i32) -> String {
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

fn civil_from_days(z: i32) -> (i32, u32, u32) {
    let z = z + 719468;
    let era = z.div_euclid(146097);
    let doe = (z - era * 146097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i32 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_negative_scale_appends_zeros() {
        assert_eq!(format_decimal(12, -2), "1200");
        assert_eq!(format_decimal(-12, -2), "-1200");
        assert_eq!(format_decimal(0, -2), "0");
        assert_eq!(format_decimal(12, 0), "12");
        assert_eq!(format_decimal(-5, 2), "-0.05");
    }
}
