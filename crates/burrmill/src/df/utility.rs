//! `DESCRIBE` and `SUMMARIZE`, as DuckDB has them, written as the `SELECT` they stand for.
//!
//! Both take a query or a table name. The statement is planned once under `LIMIT 0` for its
//! schema, which reads no data, and what that schema holds becomes a query planned in its place:
//! `DESCRIBE` a `VALUES` list of the columns, `SUMMARIZE` one aggregate branch per column.
//!
//! `SUMMARIZE`'s approximate columns are computed exactly up to [`EXACT_ROWS`] rows and estimated
//! past them, so no column is ever held whole. Up to the threshold `approx_unique` is an exact
//! `count(DISTINCT)`. The quartiles are exact over the non-null values, read where DuckDB's
//! t-digest reads while it holds every value: value `i` of `n` sits at quantile `(i + 0.5) / n`,
//! between two the answer is their interpolation, and past the first or last it is that one.
//! Past a few hundred rows DuckDB's digest has merged values and its answer drifts from the exact
//! one by a little; ours does not. A quartile that falls exactly halfway between two whole
//! numbers, days or cents rounds away from zero here; DuckDB's lands either side of it, by the
//! floating-point noise of its digest.
//!
//! The exact figures are taken over `LIMIT EXACT_ROWS + 1` rows of the input, so what they buffer
//! is bounded, and the full pass computes `approx_distinct` (HyperLogLog, as DuckDB) and
//! `approx_percentile_cont` (a t-digest, as DuckDB), which stream in constant memory. The row
//! count `n` of that full pass chooses: `n <= EXACT_ROWS` means the limited input was the whole
//! input and the exact figures stand, else the sketches do. The choice is made while the
//! statement runs, from a count it computes anyway.

use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;

use super::tables::duckdb_type;
use super::{MiniSession, df_err, dialect, plan_on_stack};
use crate::error::{BurrmillError, Result};

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Describe,
    Summarize,
}

/// `DESCRIBE`/`SUMMARIZE` and what it applies to, as a query: a table name is `SELECT * FROM` it.
fn split(sql: &str) -> Option<(Kind, String)> {
    let t = super::leading_keyword(sql);
    let word_end = t
        .find(|c: char| !(c.is_ascii_alphabetic() || c == '_'))
        .unwrap_or(t.len());
    let kind = match t[..word_end].to_ascii_uppercase().as_str() {
        "DESCRIBE" => Kind::Describe,
        "SUMMARIZE" => Kind::Summarize,
        _ => return None,
    };
    let rest = t[word_end..].trim().trim_end_matches(';').trim_end();
    if rest.is_empty() || !t[word_end..].starts_with(|c: char| c.is_whitespace() || c == '(') {
        return None;
    }
    let head = super::leading_keyword(rest);
    let first = head
        .chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect::<String>()
        .to_ascii_uppercase();
    let query =
        rest.starts_with('(') || matches!(first.as_str(), "SELECT" | "WITH" | "VALUES" | "FROM");
    Some((
        kind,
        if query {
            rest.to_string()
        } else {
            format!("SELECT * FROM {rest}")
        },
    ))
}

/// The query `sql` stands for when it is a `DESCRIBE` or a `SUMMARIZE`, else `None`.
pub(super) fn expand(
    session: &MiniSession,
    sql: &str,
    cancel: &crate::CancelToken,
    served: bool,
) -> Result<Option<String>> {
    let Some((kind, inner)) = split(sql) else {
        return Ok(None);
    };
    let plan = plan_on_stack(session, &inner, cancel, served)?;
    let plan = datafusion_expr::LogicalPlanBuilder::from(plan)
        .limit(0, Some(0))
        .and_then(|b| b.build())
        .map_err(df_err)?;
    let empty = RecordBatch::new_empty(Arc::new(plan.schema().as_arrow().clone()));
    let schema = dialect::strip_dup_suffix(empty).schema();
    Ok(Some(match kind {
        Kind::Describe => describe(&schema),
        Kind::Summarize => summarize(&schema, &inner)?,
    }))
}

fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn describe(schema: &SchemaRef) -> String {
    let rows: Vec<String> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            format!(
                "({i}, {}, {}, 'YES', CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR))",
                lit(f.name()),
                lit(&duckdb_type(f.data_type()))
            )
        })
        .collect();
    format!(
        "SELECT column_name, column_type, \"null\", key, \"default\", extra FROM (VALUES {}) \
         AS d(o, column_name, column_type, \"null\", key, \"default\", extra) ORDER BY o",
        rows.join(", ")
    )
}

/// How a column is summarised, by its type.
#[derive(Clone, Copy)]
enum Shape {
    /// Integers, decimals, floats: all six statistics.
    Number,
    /// Dates and timestamps: no standard deviation; the rest read as the type.
    Time,
    /// Text and booleans: the range and the distinct count only.
    Plain,
}

fn shape(t: &DataType) -> Option<Shape> {
    use DataType::*;
    Some(match t {
        Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 | Float32 | Float64
        | Decimal128(..) | Decimal256(..) => Shape::Number,
        Date32 | Date64 | Timestamp(_, None) => Shape::Time,
        Utf8 | Utf8View | LargeUtf8 | Boolean => Shape::Plain,
        _ => return None,
    })
}

/// Up to this many rows `SUMMARIZE` computes `approx_unique` and the quartiles exactly; past it,
/// by sketch.
pub(super) const EXACT_ROWS: u64 = 100_000;

const NULL_TEXT: &str = "CAST(NULL AS VARCHAR)";

fn summarize(schema: &SchemaRef, inner: &str) -> Result<String> {
    let names: Vec<String> = (0..schema.fields().len())
        .map(|i| format!("c{i}"))
        .collect();
    let mut branches = Vec::new();
    for (i, f) in schema.fields().iter().enumerate() {
        let t = f.data_type();
        let Some(shape) = shape(t) else {
            return Err(BurrmillError::NotAllowed(format!(
                "SUMMARIZE of column {} of type {} is not supported",
                f.name(),
                duckdb_type(t)
            )));
        };
        branches.push(branch(i, f.name(), t, shape));
    }
    Ok(format!(
        "WITH b({}) AS ({inner}) SELECT column_name, column_type, min, max, approx_unique, avg, std, \
         q25, q50, q75, count, null_percentage FROM ({}) ORDER BY o",
        names.join(", "),
        branches.join(" UNION ALL ")
    ))
}

/// A time as seconds since the epoch, a number the quartiles and the mean can be taken of.
fn seconds(c: &str, t: &DataType) -> String {
    match t {
        DataType::Date32 | DataType::Date64 => {
            format!("extract(epoch FROM CAST({c} AS TIMESTAMP))")
        }
        _ => format!("extract(epoch FROM {c})"),
    }
}

/// `v` seconds as the type the column has, as text; a mean is a timestamp whatever it is the mean of.
fn from_seconds(v: &str, t: &DataType, mean: bool) -> String {
    match t {
        DataType::Date32 | DataType::Date64 if !mean => format!(
            "CAST(CAST(to_timestamp_seconds(CAST(round({v} / 86400.0) * 86400.0 AS BIGINT)) AS DATE) AS VARCHAR)"
        ),
        _ => {
            format!("CAST(to_timestamp_micros(CAST(round({v} * 1000000.0) AS BIGINT)) AS VARCHAR)")
        }
    }
}

/// `v`, a double, as the column's type, as text.
fn from_double(v: &str, t: &DataType) -> String {
    match t {
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => {
            let scale = 10f64.powi(i32::from(*s));
            format!(
                "CAST(CAST(round({v} * {scale:.1}) / {scale:.1} AS DECIMAL({p},{s})) AS VARCHAR)"
            )
        }
        DataType::Float32 | DataType::Float64 => format!("CAST({v} AS VARCHAR)"),
        _ => format!("CAST(CAST(round({v}) AS BIGINT) AS VARCHAR)"),
    }
}

fn branch(i: usize, name: &str, t: &DataType, shape: Shape) -> String {
    let c = format!("c{i}");
    let (avg, std, quartiles) = match shape {
        Shape::Plain => (NULL_TEXT.to_string(), NULL_TEXT.to_string(), None),
        Shape::Number => (
            "CAST(av AS VARCHAR)".to_string(),
            "CAST(sd AS VARCHAR)".to_string(),
            Some(format!("CAST({c} AS DOUBLE)")),
        ),
        Shape::Time => (
            from_seconds("av", t, true),
            NULL_TEXT.to_string(),
            Some(seconds(&c, t)),
        ),
    };
    let x = quartiles
        .clone()
        .unwrap_or_else(|| "CAST(NULL AS DOUBLE)".into());
    let sd = match shape {
        Shape::Number => format!("stddev_samp(CAST({c} AS DOUBLE))"),
        _ => "CAST(NULL AS DOUBLE)".into(),
    };
    let sketch = match &quartiles {
        None => String::new(),
        Some(x) => format!(
            ", approx_percentile_cont({x}, 0.25) AS sa, approx_percentile_cont({x}, 0.5) AS sb, \
             approx_percentile_cont({x}, 0.75) AS sc"
        ),
    };
    // `approx_distinct` hashes integers and text; any other type goes in as its text.
    let hashed = match t {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Utf8
        | DataType::Utf8View
        | DataType::LargeUtf8 => c.clone(),
        _ => format!("CAST({c} AS VARCHAR)"),
    };
    let aggregates = format!(
        "SELECT min({c}) AS mn, max({c}) AS mx, approx_distinct({hashed}) AS au, avg({x}) AS av, \
         {sd} AS sd, count(*) AS n, count({c}) AS nn{sketch} FROM b"
    );
    let (q, join) = match quartiles {
        None => (
            [
                NULL_TEXT.to_string(),
                NULL_TEXT.to_string(),
                NULL_TEXT.to_string(),
            ],
            String::new(),
        ),
        Some(x) => {
            // Row `r` (from 1) of `n` sits at position `r - 1`; the quartile is at `p`, never
            // below the first or past the last, and each row weighs `1 - distance` from it, which
            // is its two neighbours' interpolation and no one else's.
            let at = |q: f64| {
                format!(
                    "sum(x * greatest(0.0, 1.0 - abs(r - 1.0 - greatest(0.0, least(n - 1.0, {q} * n - 0.5)))))"
                )
            };
            let x = x.replace(&c, "y");
            let sub = format!(
                "(SELECT {} AS qa, {} AS qb, {} AS qc FROM (SELECT x, row_number() OVER (ORDER BY x) AS r, \
                 count(*) OVER () AS n FROM (SELECT {x} AS x FROM (SELECT {c} AS y FROM b LIMIT {}) AS l) AS v \
                 WHERE x IS NOT NULL) AS w) AS q",
                at(0.25),
                at(0.5),
                at(0.75),
                EXACT_ROWS + 1
            );
            let conv = |v: &str| match shape {
                Shape::Time => from_seconds(v, t, false),
                _ => from_double(v, t),
            };
            let pick = |e: &str, s: &str| {
                conv(&format!(
                    "(CASE WHEN n <= {EXACT_ROWS} THEN {e} ELSE {s} END)"
                ))
            };
            (
                [pick("qa", "sa"), pick("qb", "sb"), pick("qc", "sc")],
                format!(" CROSS JOIN {sub}"),
            )
        }
    };
    format!(
        "SELECT {i} AS o, {} AS column_name, {} AS column_type, CAST(mn AS VARCHAR) AS min, \
         CAST(mx AS VARCHAR) AS max, CAST(CASE WHEN n <= {EXACT_ROWS} THEN eu ELSE au END AS BIGINT) AS approx_unique, {avg} AS avg, {std} AS std, \
         {} AS q25, {} AS q50, {} AS q75, n AS count, \
         CASE WHEN n = 0 THEN NULL ELSE CAST(round((n - nn) * 100.0 / n, 2) AS DECIMAL(9,2)) END \
         AS null_percentage FROM ({aggregates}) AS a \
         CROSS JOIN (SELECT count(DISTINCT y) AS eu FROM (SELECT {c} AS y FROM b LIMIT {}) AS u) AS e{join}",
        lit(name),
        lit(&duckdb_type(t)),
        q[0],
        q[1],
        q[2],
        EXACT_ROWS + 1
    )
}
