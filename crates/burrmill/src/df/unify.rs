//! One schema for a table of several Parquet files.
//!
//! The first file in path order names the columns and types them, as DuckDB's `read_parquet`, but
//! a column is nullable if any file says so. A later file is read only where its values reach the
//! first's type unchanged and a filter means the same on both sides of the conversion: DataFusion
//! rewrites `CAST(column AS table_type) = literal` into a comparison in the file's own type, which
//! answers wrongly wherever the file's type cannot hold the literal. Anything else is refused.
//!
//! A nest's segments are one table that grew, so there [`union`] reads them by name, whichever comes
//! first, and takes the type both convert to.

use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef, Schema};

use crate::error::{BurrmillError, Result};

/// The schema of `table` over `files`, each a name for messages and its schema, in path order.
pub(super) fn unify<'a>(
    table: &str,
    mut files: impl Iterator<Item = (&'a str, &'a Schema)>,
) -> Result<Schema> {
    let Some((first_file, first)) = files.next() else {
        return Ok(Schema::empty());
    };
    let mut fields: Vec<FieldRef> = first.fields().iter().cloned().collect();
    for (file, schema) in files {
        for field in &mut fields {
            let name = field.name();
            let Some((_, later)) = schema.fields().find(name) else {
                let other = schema
                    .fields()
                    .iter()
                    .find(|f| f.name().eq_ignore_ascii_case(name));
                let found = other.map_or(String::new(), |f| {
                    format!(" (it has {}, which differs in case)", f.name())
                });
                return Err(BurrmillError::Config(format!(
                    "{table}: {file} has no column {name}, which {first_file} has{found}"
                )));
            };
            *field = merge(field, later, false)
                .map_err(|why| mismatch(table, file, first_file, &why))?;
        }
    }
    Ok(Schema::new(fields))
}

fn mismatch(table: &str, file: &str, first_file: &str, why: &str) -> BurrmillError {
    BurrmillError::Config(format!(
        "{table}: {file} cannot be read with the types of {first_file}: column {why}"
    ))
}

/// The schema of `table` over every column any of `files` has, as DuckDB's `union_by_name`: a
/// column, or a struct's member, that a file lacks is nullable and reads NULL there. Columns are in
/// the order the files first name them.
pub(super) fn union<'a>(
    table: &str,
    files: impl Iterator<Item = (&'a str, &'a Schema)>,
) -> Result<Schema> {
    let mut files = files.peekable();
    let Some(&(first_file, first)) = files.peek() else {
        return Ok(Schema::empty());
    };
    let mut fields: Vec<FieldRef> = first.fields().iter().cloned().collect();
    let mut schemas = Vec::new();
    for (file, schema) in files {
        for later in schema.fields() {
            match fields.iter_mut().find(|f| f.name() == later.name()) {
                Some(field) => {
                    *field = merge(field, later, true)
                        .map_err(|why| mismatch(table, file, first_file, &why))?;
                }
                None => fields.push(Arc::clone(later)),
            }
        }
        schemas.push(schema.clone());
    }
    absent_is_null(table, &Schema::new(fields), &schemas)
}

/// Marks each field of `merged` nullable that some of `schemas` lacks, at any depth of struct, and
/// refuses two names that differ only in case and come from different files: a by-name union reads
/// a column a file lacks as NULL.
pub(super) fn absent_is_null(table: &str, merged: &Schema, schemas: &[Schema]) -> Result<Schema> {
    let each: Vec<_> = schemas.iter().map(|s| Some(s.fields())).collect();
    let fields = by_name(merged.fields(), &each).map_err(|name| {
        BurrmillError::Config(format!(
            "{table}: its files name the column {name} in different cases"
        ))
    })?;
    Ok(Schema::new(fields))
}

fn by_name(
    merged: &arrow::datatypes::Fields,
    schemas: &[Option<&arrow::datatypes::Fields>],
) -> std::result::Result<Vec<FieldRef>, String> {
    merged
        .iter()
        .map(|field| {
            let name = field.name();
            let found: Vec<Option<&FieldRef>> = schemas
                .iter()
                .map(|s| s.and_then(|s| s.find(name).map(|(_, f)| f)))
                .collect();
            let variant = merged
                .iter()
                .any(|o| o.name() != name && o.name().eq_ignore_ascii_case(name));
            if variant && found.iter().any(Option::is_none) {
                return Err(name.clone());
            }
            let mut out = field.as_ref().clone();
            if found.iter().any(|f| f.is_none_or(|f| f.is_nullable())) {
                out = out.with_nullable(true);
            }
            if let DataType::Struct(children) = field.data_type() {
                let inner: Vec<_> = found
                    .iter()
                    .map(|f| match f.map(|f| f.data_type()) {
                        Some(DataType::Struct(c)) => Some(c),
                        _ => None,
                    })
                    .collect();
                out = out.with_data_type(DataType::Struct(by_name(children, &inner)?.into()));
            }
            Ok(Arc::new(out))
        })
        .collect()
}

/// `first` with the nullability of `later` too, or why `later`'s values cannot be read as
/// `first`'s type.
fn merge(first: &FieldRef, later: &FieldRef, union: bool) -> std::result::Result<FieldRef, String> {
    let name = first.name();
    let data_type = merge_type(first.data_type(), later.data_type(), union)
        .map_err(|why| format!("{name}{why}"))?;
    let null = |f: &FieldRef| *f.data_type() == DataType::Null;
    let nullable = first.is_nullable() || later.is_nullable() || null(first) || null(later);
    Ok(Arc::new(
        first
            .as_ref()
            .clone()
            .with_data_type(data_type)
            .with_nullable(nullable),
    ))
}

/// The error continues a column's name: a path into it, then the two types.
fn merge_type(
    first: &DataType,
    later: &DataType,
    union: bool,
) -> std::result::Result<DataType, String> {
    use DataType as T;
    let refused = || Err(format!(" is {later} there and {first} here"));
    match (first, later) {
        (T::Struct(a), T::Struct(b)) => {
            let mut fields = Vec::with_capacity(a.len());
            for field in a {
                fields.push(match b.find(field.name()) {
                    Some((_, other)) => {
                        merge(field, other, union).map_err(|why| format!(".{why}"))?
                    }
                    // A member a file lacks reads as NULL, as DuckDB reads it.
                    None => {
                        if let Some(other) = b
                            .iter()
                            .find(|f| f.name().eq_ignore_ascii_case(field.name()))
                        {
                            return Err(format!(
                                ".{} is named {} there, which differs in case",
                                field.name(),
                                other.name()
                            ));
                        }
                        Arc::new(field.as_ref().clone().with_nullable(true))
                    }
                });
            }
            for other in b.iter().filter(|_| union) {
                if a.find(other.name()).is_some() {
                    continue;
                }
                if a.iter()
                    .any(|f| f.name().eq_ignore_ascii_case(other.name()))
                {
                    return Err(format!(
                        ".{} is in two files in different cases",
                        other.name()
                    ));
                }
                fields.push(Arc::new(other.as_ref().clone().with_nullable(true)));
            }
            Ok(T::Struct(fields.into()))
        }
        (T::List(a), T::List(b) | T::LargeList(b)) => Ok(T::List(merge(a, b, union)?)),
        (T::LargeList(a), T::List(b) | T::LargeList(b)) => Ok(T::LargeList(merge(a, b, union)?)),
        (T::FixedSizeList(a, n), T::FixedSizeList(b, m)) if n == m => {
            Ok(T::FixedSizeList(merge(a, b, union)?, *n))
        }
        (T::Map(a, sorted), T::Map(b, _)) => Ok(T::Map(merge(a, b, union)?, *sorted)),
        // The first file's type stays unless the union takes another over the encoded values.
        (_, T::Dictionary(_, value)) => {
            let taken = merge_type(first, value, union)?;
            Ok(if union && taken != *first {
                taken
            } else {
                first.clone()
            })
        }
        (T::Dictionary(_, value), _) => {
            let taken = merge_type(value, later, union)?;
            Ok(if union && taken != **value {
                taken
            } else {
                first.clone()
            })
        }
        (T::Null, _) if union => Ok(later.clone()),
        // Text holds an integer or a boolean as written, and "007" stays "007".
        _ if union && text(later) && (first.is_integer() || *first == T::Boolean) => {
            Ok(later.clone())
        }
        _ if exact(first, later) => Ok(first.clone()),
        _ if union && exact(later, first) => Ok(later.clone()),
        _ => refused(),
    }
}

fn text(t: &DataType) -> bool {
    use DataType as T;
    matches!(t, T::Utf8 | T::LargeUtf8 | T::Utf8View)
}

fn utc(zone: &str) -> bool {
    matches!(zone, "UTC" | "Etc/UTC" | "+00:00" | "Z")
}

/// Whether a scalar column of type `later` reads as `first` with every answer unchanged. A value
/// that does not fit is an error when it is read, so integers of any width are exact.
fn exact(first: &DataType, later: &DataType) -> bool {
    use DataType as T;
    let binary = |t: &T| matches!(t, T::Binary | T::LargeBinary | T::BinaryView);
    let decimal = |t: &T| match *t {
        T::Decimal32(p, s) | T::Decimal64(p, s) | T::Decimal128(p, s) | T::Decimal256(p, s) => {
            Some((p, s))
        }
        _ => None,
    };
    if first == later || *later == T::Null {
        return true;
    }
    if let Some((_, scale)) = decimal(first) {
        return later.is_integer() || decimal(later).is_some_and(|(_, s)| s <= scale);
    }
    match first {
        t if t.is_integer() => later.is_integer() || *later == T::Boolean || text(later),
        T::Float32 => matches!(
            later,
            T::Float16 | T::Int8 | T::Int16 | T::UInt8 | T::UInt16
        ),
        // A DECIMAL of fifteen digits or fewer converts to the nearest DOUBLE.
        T::Float64 => {
            matches!(later, T::Float16 | T::Float32)
                || later.is_integer()
                || decimal(later).is_some_and(|(p, _)| p <= 15)
        }
        t if text(t) => text(later) || later.is_integer() || *later == T::Boolean,
        t if binary(t) => binary(later),
        // A zoned value is an instant and a naive one a wall clock: they agree in UTC only.
        T::Timestamp(unit, zone) => match later {
            T::Timestamp(u, other) => {
                u == unit
                    && match (zone, other) {
                        (Some(z), None) | (None, Some(z)) => utc(z),
                        _ => true,
                    }
            }
            // A date is a wall clock too.
            T::Date32 => zone.as_deref().is_none_or(utc),
            _ => false,
        },
        _ => false,
    }
}
