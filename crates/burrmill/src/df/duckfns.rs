//! DuckDB functions DataFusion lacks or spells differently, each as measured on DuckDB 1.5 with
//! `burrmill-bench duck-eval`. Burrmill runs in UTC, so every timestamp here is read in UTC.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Int8Builder, Int64Builder, ListBuilder, StringBuilder,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, TimeUnit};
use chrono::{DateTime, Datelike, NaiveDateTime, Timelike};
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

fn udf(f: impl ScalarUDFImpl + 'static) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::from(f))
}

pub fn all() -> Vec<Arc<ScalarUDF>> {
    vec![
        udf(Strftime(Signature::user_defined(Volatility::Immutable))),
        udf(DateDiff(
            Signature::user_defined(Volatility::Immutable),
            vec!["datediff".into()],
        )),
        udf(RegexpExtract(Signature::user_defined(
            Volatility::Immutable,
        ))),
        udf(Sign(Signature::user_defined(Volatility::Immutable))),
        udf(RegexpReplace(Signature::user_defined(
            Volatility::Immutable,
        ))),
        udf(Json {
            sig: Signature::user_defined(Volatility::Immutable),
            kind: JsonKind::Extract,
        }),
        udf(Json {
            sig: Signature::user_defined(Volatility::Immutable),
            kind: JsonKind::ExtractString,
        }),
        udf(Json {
            sig: Signature::user_defined(Volatility::Immutable),
            kind: JsonKind::Type,
        }),
        udf(TryMark(Signature::user_defined(Volatility::Immutable))),
        udf(FromJson(Signature::user_defined(Volatility::Immutable))),
        udf(Len(Signature::user_defined(Volatility::Immutable))),
        udf(Strlen(Signature::user_defined(Volatility::Immutable))),
        udf(Cardinality(Signature::any(1, Volatility::Immutable))),
        udf(Substr(Signature::user_defined(Volatility::Immutable))),
        udf(ConcatWs(Signature::user_defined(Volatility::Immutable))),
        udf(StringSplit(
            Signature::user_defined(Volatility::Immutable),
            vec!["str_split".into(), "string_to_array".into()],
        )),
        // Volatile, or the simplifier folds `error('x')` at planning and fails every statement
        // that merely contains it.
        error_udf(),
        udf(Hex(Signature::user_defined(Volatility::Immutable))),
        udf(Typeof(Signature::any(1, Volatility::Immutable))),
    ]
}

/// `typeof(x)`: the type of `x` as DuckDB names it. A `HUGEINT` is carried as `DECIMAL(38,0)` here
/// and is named so.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Typeof(Signature);

impl ScalarUDFImpl for Typeof {
    fn name(&self) -> &str {
        "typeof"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let name = match args.args[0].data_type() {
            DataType::Null => "\"NULL\"".to_string(),
            t => super::tables::duckdb_type(&t),
        };
        Ok(ColumnarValue::Scalar(datafusion_common::ScalarValue::Utf8(
            Some(name),
        )))
    }
}

/// `hex(x)` as DuckDB prints it, upper case without leading zeros: an integer as its 64-bit two's
/// complement (a HUGEINT as its 128-bit one), text or bytes as their bytes.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Hex(Signature);

impl ScalarUDFImpl for Hex {
    fn name(&self) -> &str {
        "hex"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [t] if t.is_integer() || t.is_null() => Ok(vec![DataType::Int64]),
            [t @ DataType::Decimal128(_, 0)] => Ok(vec![t.clone()]),
            [DataType::Binary | DataType::LargeBinary | DataType::BinaryView] => {
                Ok(vec![DataType::Binary])
            }
            [DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View] => Ok(vec![DataType::Utf8]),
            _ => plan_err!("hex takes an integer, text or bytes"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let mut b = StringBuilder::new();
        let bytes = |v: &[u8]| v.iter().map(|x| format!("{x:02X}")).collect::<String>();
        match a.data_type() {
            DataType::Int64 => {
                let a = a.as_primitive::<arrow::datatypes::Int64Type>();
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null()
                    } else {
                        b.append_value(format!("{:X}", a.value(i)))
                    }
                }
            }
            // HUGEINT, as its 128-bit two's complement.
            DataType::Decimal128(..) => {
                let a = a.as_primitive::<arrow::datatypes::Decimal128Type>();
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null()
                    } else {
                        b.append_value(format!("{:X}", a.value(i)))
                    }
                }
            }
            DataType::Binary => {
                let a = a.as_binary::<i32>();
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null()
                    } else {
                        b.append_value(bytes(a.value(i)))
                    }
                }
            }
            _ => {
                let a = a.as_string::<i32>();
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null()
                    } else {
                        b.append_value(bytes(a.value(i).as_bytes()))
                    }
                }
            }
        }
        scalar_out(scalar, Arc::new(b.finish()))
    }
}

pub(super) fn error_udf() -> Arc<ScalarUDF> {
    udf(Error(Signature::user_defined(Volatility::Volatile)))
}

/// `error(text)`: fails the statement with `text` wherever a row reaches it. Typed NULL, as DuckDB
/// types it, so it sits in any `CASE` branch.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Error(Signature);

impl ScalarUDFImpl for Error {
    fn name(&self) -> &str {
        "error"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [_] => Ok(vec![DataType::Utf8]),
            _ => plan_err!("error takes one argument"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Null)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.number_rows == 0 {
            return Ok(ColumnarValue::Scalar(ScalarValue::Null));
        }
        let text = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let text = text.as_string::<i32>();
        exec_err!("{}", if text.is_null(0) { "" } else { text.value(0) })
    }
}

fn scalar_out(scalar: bool, out: ArrayRef) -> Result<ColumnarValue> {
    Ok(if scalar {
        ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?)
    } else {
        ColumnarValue::Array(out)
    })
}

fn is_time(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Timestamp(..) | DataType::Date32 | DataType::Date64
    )
}

/// Any timestamp or date as microseconds since the epoch, UTC.
fn micros(a: &ArrayRef) -> Result<ArrayRef> {
    Ok(cast(a, &DataType::Timestamp(TimeUnit::Microsecond, None))?)
}

fn naive(us: i64) -> Option<NaiveDateTime> {
    DateTime::from_timestamp_micros(us).map(|d| d.naive_utc())
}

/// `CAST(timestamp AS VARCHAR)` as DuckDB writes it: a space, the fraction's trailing zeros
/// dropped, and `+00` on one with a zone.
pub fn timestamp_text(us: i64, zoned: bool) -> Option<String> {
    // The date as DuckDB writes it, `(BC)` and years past chrono's included.
    let day = us.div_euclid(86_400_000_000);
    let secs = us.rem_euclid(86_400_000_000) / 1_000_000;
    let mut s = format!(
        "{} {:02}:{:02}:{:02}",
        super::temporal::date_text(day),
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    );
    let frac = us.rem_euclid(1_000_000);
    if frac != 0 {
        s.push_str(format!(".{frac:06}").trim_end_matches('0'));
    }
    if zoned {
        s.push_str("+00");
    }
    Some(s)
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampText(pub Signature);

impl ScalarUDFImpl for TimestampText {
    fn name(&self) -> &str {
        "burrmill_timestamp_text"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        Ok(args.to_vec())
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let zoned = matches!(a.data_type(), DataType::Timestamp(_, Some(_)));
        let us = micros(&a)?;
        let us = us.as_primitive::<arrow::datatypes::TimestampMicrosecondType>();
        let mut b = StringBuilder::new();
        for i in 0..us.len() {
            match us
                .is_valid(i)
                .then(|| timestamp_text(us.value(i), zoned))
                .flatten()
            {
                Some(s) => b.append_value(s),
                None => b.append_null(),
            }
        }
        scalar_out(scalar, Arc::new(b.finish()))
    }
}

/// Returns its argument, declared nullable. See `dialect::case_nullability`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Nullable(pub Signature);

impl ScalarUDFImpl for Nullable {
    fn name(&self) -> &str {
        "burrmill_nullable"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        Ok(args.to_vec())
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(args[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(args.args[0].clone())
    }
}

/// One step of a DuckDB JSON path.
#[derive(Debug, PartialEq)]
enum Step {
    Key(String),
    Index(i64),
}

/// A DuckDB JSON path: `$` then `.key`, `."quoted key"`, `[n]` or `[#-n]` (from the end); a string
/// without `$` is one key. `None` for a path it does not read, which is refused.
fn json_path(p: &str) -> Option<Vec<Step>> {
    let Some(mut rest) = p.strip_prefix('$') else {
        return Some(vec![Step::Key(p.to_string())]);
    };
    let mut steps = Vec::new();
    while !rest.is_empty() {
        if let Some(r) = rest.strip_prefix(".\"") {
            let end = r.find('"')?;
            steps.push(Step::Key(r[..end].to_string()));
            rest = &r[end + 1..];
        } else if let Some(r) = rest.strip_prefix('.') {
            let end = r.find(['.', '[']).unwrap_or(r.len());
            steps.push(Step::Key(r[..end].to_string()));
            rest = &r[end..];
        } else {
            let r = rest.strip_prefix('[')?;
            let end = r.find(']')?;
            let inner = &r[..end];
            let i = match inner.strip_prefix('#') {
                Some("") => return None,
                Some(from_end) => from_end.parse::<i64>().ok().filter(|n| *n < 0)?,
                None => inner.parse::<i64>().ok().filter(|n| *n >= 0)?,
            };
            steps.push(Step::Index(i));
            rest = &r[end + 1..];
        }
    }
    Some(steps)
}

fn json_walk<'a>(mut v: &'a serde_json::Value, steps: &[Step]) -> Option<&'a serde_json::Value> {
    for s in steps {
        v = match (s, v) {
            (Step::Key(k), serde_json::Value::Object(m)) => m.get(k)?,
            (Step::Index(i), serde_json::Value::Array(a)) => {
                let i = if *i < 0 { a.len() as i64 + i } else { *i };
                a.get(usize::try_from(i).ok()?)?
            }
            _ => return None,
        };
    }
    Some(v)
}

fn json_type_name(v: &serde_json::Value) -> &'static str {
    match v {
        serde_json::Value::Null => "NULL",
        serde_json::Value::Bool(_) => "BOOLEAN",
        // DuckDB reads a non-negative integer as UBIGINT, a negative one as BIGINT.
        serde_json::Value::Number(n) if n.is_u64() => "UBIGINT",
        serde_json::Value::Number(n) if n.is_i64() => "BIGINT",
        serde_json::Value::Number(_) => "DOUBLE",
        serde_json::Value::String(_) => "VARCHAR",
        serde_json::Value::Array(_) => "ARRAY",
        serde_json::Value::Object(_) => "OBJECT",
    }
}

#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
enum JsonKind {
    Extract,
    ExtractString,
    Type,
}

/// `json_extract` (the value as JSON text, as DuckDB's JSON type prints), `json_extract_string`
/// (a string's own text, NULL for JSON null) and `json_type`, over DuckDB's paths. Malformed JSON
/// is refused, as DuckDB refuses it; a path that finds nothing is NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Json {
    sig: Signature,
    kind: JsonKind,
}

impl ScalarUDFImpl for Json {
    fn name(&self) -> &str {
        match self.kind {
            JsonKind::Extract => "json_extract",
            JsonKind::ExtractString => "json_extract_string",
            JsonKind::Type => "json_type",
        }
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [j] if self.kind == JsonKind::Type => Ok(vec![coerce_text(j)]),
            [j, p] if p.is_integer() => Ok(vec![coerce_text(j), DataType::Int64]),
            [j, p] => Ok(vec![coerce_text(j), coerce_text(p)]),
            _ => plan_err!("{} takes JSON text and a path", self.name()),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let doc = cast(&arrays[0], &DataType::Utf8)?;
        let doc = doc.as_string::<i32>();
        let path = arrays.get(1);
        let mut b = StringBuilder::new();
        for i in 0..doc.len() {
            let steps = match path {
                None => Some(vec![]),
                Some(p) if p.is_null(i) => None,
                Some(p) if p.data_type().is_integer() => Some(vec![Step::Index(
                    p.as_primitive::<arrow::datatypes::Int64Type>().value(i),
                )]),
                Some(p) => {
                    let text = cast(p, &DataType::Utf8)?;
                    let text = text.as_string::<i32>().value(i).to_string();
                    match json_path(&text) {
                        Some(s) => Some(s),
                        None => return exec_err!("Binder Error: JSON path error near '{text}'"),
                    }
                }
            };
            if doc.is_null(i) || steps.is_none() {
                b.append_null();
                continue;
            }
            let v: serde_json::Value = serde_json::from_str(doc.value(i)).map_err(|e| {
                datafusion_common::DataFusionError::Execution(format!(
                    "Invalid Input Error: Malformed JSON: {e}. Input: \"{}\"",
                    doc.value(i)
                ))
            })?;
            let found = json_walk(&v, steps.as_deref().unwrap_or(&[]));
            match (self.kind, found) {
                (_, None) => b.append_null(),
                (JsonKind::Type, Some(v)) => b.append_value(json_type_name(v)),
                (JsonKind::ExtractString, Some(serde_json::Value::Null)) => b.append_null(),
                (JsonKind::ExtractString, Some(serde_json::Value::String(s))) => b.append_value(s),
                (_, Some(v)) => {
                    b.append_value(serde_json::to_string(v).map_err(|e| {
                        datafusion_common::DataFusionError::Execution(e.to_string())
                    })?)
                }
            }
        }
        scalar_out(scalar, Arc::new(b.finish()))
    }
}

/// The type a DuckDB JSON structure names: a type name, `[T]` for a list, `{"k": T}` for a struct.
fn structure_type(v: &serde_json::Value) -> Result<DataType> {
    use arrow::datatypes::Field;
    Ok(match v {
        serde_json::Value::String(t) => match t.to_ascii_uppercase().as_str() {
            "VARCHAR" | "TEXT" | "STRING" | "JSON" => DataType::Utf8,
            "BOOLEAN" | "BOOL" => DataType::Boolean,
            "TINYINT" => DataType::Int8,
            "SMALLINT" => DataType::Int16,
            "INTEGER" | "INT" => DataType::Int32,
            "BIGINT" => DataType::Int64,
            "UTINYINT" => DataType::UInt8,
            "USMALLINT" => DataType::UInt16,
            "UINTEGER" => DataType::UInt32,
            "UBIGINT" => DataType::UInt64,
            "HUGEINT" => DataType::Decimal128(38, 0),
            "DOUBLE" => DataType::Float64,
            "FLOAT" | "REAL" => DataType::Float32,
            other => return plan_err!("from_json: type {other} is not supported here"),
        },
        serde_json::Value::Array(a) if a.len() == 1 => {
            DataType::List(Arc::new(Field::new("l", structure_type(&a[0])?, true)))
        }
        serde_json::Value::Object(m) => DataType::Struct(
            m.iter()
                .map(|(k, t)| Ok(Field::new(k, structure_type(t)?, true)))
                .collect::<Result<Vec<_>>>()?
                .into(),
        ),
        other => return plan_err!("from_json: structure {other} is not one DuckDB reads"),
    })
}

/// A JSON value as `t`, as DuckDB's `from_json` converts it: text to a number where it parses, a
/// scalar to text, NULL where it does not convert.
fn json_array(t: &DataType, values: &[Option<&serde_json::Value>]) -> Result<ArrayRef> {
    use arrow::array::*;
    use serde_json::Value as V;
    let text = |v: &V| match v {
        V::String(s) => Some(s.clone()),
        V::Null => None,
        other => serde_json::to_string(other).ok(),
    };
    let int = |v: &V| -> Option<i128> {
        match v {
            V::Number(n) => n
                .as_i64()
                .map(i128::from)
                .or_else(|| n.as_u64().map(i128::from)),
            V::String(s) => s.trim().parse::<i128>().ok(),
            V::Bool(b) => Some(*b as i128),
            _ => None,
        }
    };
    let float = |v: &V| -> Option<f64> {
        match v {
            V::Number(n) => n.as_f64(),
            V::String(s) => s.trim().parse::<f64>().ok(),
            _ => None,
        }
    };
    macro_rules! ints {
        ($b:ty, $t:ty) => {{
            let mut b = <$b>::with_capacity(values.len());
            for v in values {
                b.append_option(v.and_then(|v| int(v)).and_then(|n| <$t>::try_from(n).ok()));
            }
            Arc::new(b.finish()) as ArrayRef
        }};
    }
    Ok(match t {
        DataType::Utf8 => Arc::new(
            values
                .iter()
                .map(|v| v.and_then(text))
                .collect::<StringArray>(),
        ),
        DataType::Boolean => Arc::new(
            values
                .iter()
                .map(|v| match v {
                    Some(V::Bool(b)) => Some(*b),
                    Some(V::String(s)) if s.eq_ignore_ascii_case("true") => Some(true),
                    Some(V::String(s)) if s.eq_ignore_ascii_case("false") => Some(false),
                    Some(V::Number(n)) => n.as_f64().map(|f| f != 0.0),
                    _ => None,
                })
                .collect::<BooleanArray>(),
        ),
        DataType::Int8 => ints!(Int8Builder, i8),
        DataType::Int16 => ints!(Int16Builder, i16),
        DataType::Int32 => ints!(Int32Builder, i32),
        DataType::Int64 => ints!(Int64Builder, i64),
        DataType::UInt8 => ints!(UInt8Builder, u8),
        DataType::UInt16 => ints!(UInt16Builder, u16),
        DataType::UInt32 => ints!(UInt32Builder, u32),
        DataType::UInt64 => ints!(UInt64Builder, u64),
        DataType::Decimal128(p, sc) => {
            let mut b = Decimal128Builder::with_capacity(values.len());
            for v in values {
                b.append_option(v.and_then(&int));
            }
            Arc::new(b.finish().with_precision_and_scale(*p, *sc)?)
        }
        DataType::Float64 => Arc::new(
            values
                .iter()
                .map(|v| v.and_then(float))
                .collect::<Float64Array>(),
        ),
        DataType::Float32 => Arc::new(
            values
                .iter()
                .map(|v| v.and_then(float).map(|f| f as f32))
                .collect::<Float32Array>(),
        ),
        DataType::List(f) => {
            let mut offsets = vec![0i32];
            let mut items: Vec<Option<&V>> = Vec::new();
            let mut valid = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    Some(V::Array(a)) => {
                        items.extend(a.iter().map(Some));
                        valid.push(true);
                    }
                    _ => valid.push(false),
                }
                offsets.push(items.len() as i32);
            }
            let child = json_array(f.data_type(), &items)?;
            Arc::new(ListArray::try_new(
                Arc::clone(f),
                arrow::buffer::OffsetBuffer::new(offsets.into()),
                child,
                Some(arrow::buffer::NullBuffer::from(valid)),
            )?)
        }
        DataType::Struct(fields) => {
            let valid: Vec<bool> = values
                .iter()
                .map(|v| matches!(v, Some(V::Object(_))))
                .collect();
            let children = fields
                .iter()
                .map(|f| {
                    let vs: Vec<Option<&V>> = values
                        .iter()
                        .map(|v| match v {
                            Some(V::Object(m)) => m.get(f.name()),
                            _ => None,
                        })
                        .collect();
                    json_array(f.data_type(), &vs)
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new(
                fields.clone(),
                children,
                Some(arrow::buffer::NullBuffer::from(valid)),
            )?)
        }
        other => return exec_err!("from_json: {other} is not supported here"),
    })
}

/// `from_json(json, structure)`: the document as the typed value its (literal) structure names.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FromJson(Signature);

impl ScalarUDFImpl for FromJson {
    fn name(&self) -> &str {
        "from_json"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [j, s] => Ok(vec![coerce_text(j), coerce_text(s)]),
            _ => plan_err!("from_json takes JSON text and a structure"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        plan_err!("from_json's type comes from its structure")
    }
    fn return_field_from_args(
        &self,
        args: datafusion_expr::ReturnFieldArgs,
    ) -> Result<arrow::datatypes::FieldRef> {
        let Some(Some(structure)) = args.scalar_arguments.get(1) else {
            return plan_err!("from_json needs its structure as a literal");
        };
        let Some(text) = structure.try_as_str().flatten() else {
            return plan_err!("from_json needs its structure as text");
        };
        let v: serde_json::Value = serde_json::from_str(text).map_err(|e| {
            datafusion_common::DataFusionError::Plan(format!("from_json structure: {e}"))
        })?;
        Ok(Arc::new(arrow::datatypes::Field::new(
            self.name(),
            structure_type(&v)?,
            true,
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let doc = cast(&arrays[0], &DataType::Utf8)?;
        let doc = doc.as_string::<i32>();
        let parsed = (0..doc.len())
            .map(|i| {
                if doc.is_null(i) {
                    return Ok(None);
                }
                serde_json::from_str::<serde_json::Value>(doc.value(i))
                    .map(Some)
                    .map_err(|e| {
                        datafusion_common::DataFusionError::Execution(format!(
                            "Invalid Input Error: Malformed JSON: {e}"
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let refs: Vec<Option<&serde_json::Value>> = parsed.iter().map(|v| v.as_ref()).collect();
        let out = json_array(args.return_field.data_type(), &refs)?;
        scalar_out(scalar, out)
    }
}

/// DuckDB's `len`: a list's element count or a string's character count, as BIGINT.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Len(Signature);

impl ScalarUDFImpl for Len {
    fn name(&self) -> &str {
        "len"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [t @ (DataType::List(_) | DataType::LargeList(_))] => Ok(vec![t.clone()]),
            [t] if t.is_null() => Ok(vec![DataType::Utf8]),
            [t] => Ok(vec![coerce_text(t)]),
            _ => plan_err!("len takes a list or a string"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let mut b = Int64Builder::with_capacity(a.len());
        match a.data_type() {
            DataType::List(_) => {
                let l = a.as_list::<i32>();
                for i in 0..l.len() {
                    b.append_option(l.is_valid(i).then(|| l.value_length(i) as i64));
                }
            }
            DataType::LargeList(_) => {
                let l = a.as_list::<i64>();
                for i in 0..l.len() {
                    b.append_option(l.is_valid(i).then(|| l.value_length(i)));
                }
            }
            _ => {
                let t = cast(&a, &DataType::Utf8)?;
                let t = t.as_string::<i32>();
                for i in 0..t.len() {
                    b.append_option(t.is_valid(i).then(|| t.value(i).chars().count() as i64));
                }
            }
        }
        scalar_out(scalar, Arc::new(b.finish()))
    }
}

/// DuckDB's `strlen`: a string's length in bytes, as BIGINT. It takes text only.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Strlen(Signature);

impl ScalarUDFImpl for Strlen {
    fn name(&self) -> &str {
        "strlen"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [t] if is_text(t) => Ok(vec![coerce_text(t)]),
            [DataType::Dictionary(_, v)] if is_text(v) => Ok(vec![DataType::Utf8]),
            _ => plan_err!("Binder Error: strlen takes one string"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let bytes = arrow::compute::kernels::length::length(&a)?;
        scalar_out(scalar, cast(&bytes, &DataType::Int64)?)
    }
}

/// DuckDB's `cardinality`: a list's or map's entry count at its top level, NULL for NULL.
/// DataFusion's counts every element at every depth.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Cardinality(Signature);

impl ScalarUDFImpl for Cardinality {
    fn name(&self) -> &str {
        "burrmill_cardinality"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [
                DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(..)
                | DataType::Map(..)
                | DataType::Null,
            ] => Ok(DataType::Int64),
            _ => plan_err!("cardinality takes a list or a map"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let mut b = Int64Builder::with_capacity(a.len());
        for i in 0..a.len() {
            b.append_option(
                (a.data_type() != &DataType::Null && a.is_valid(i)).then(|| match a.data_type() {
                    DataType::List(_) => a.as_list::<i32>().value_length(i) as i64,
                    DataType::LargeList(_) => a.as_list::<i64>().value_length(i),
                    DataType::FixedSizeList(..) => i64::from(a.as_fixed_size_list().value_length()),
                    DataType::Map(..) => a.as_map().value_length(i) as i64,
                    _ => 0,
                }),
            );
        }
        scalar_out(scalar, Arc::new(b.finish()))
    }
}

/// `TRY(x)` as written; `dialect::try_as_duckdb` replaces it once types are known.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TryMark(Signature);

impl ScalarUDFImpl for TryMark {
    fn name(&self) -> &str {
        "try"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [t] => Ok(vec![t.clone()]),
            _ => plan_err!("TRY takes one expression"),
        }
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(args[0].clone())
    }
    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("TRY was not planned")
    }
}

/// A function call under `TRY`: evaluated for the batch, and where that fails, row by row with
/// NULL for each row that fails, as DuckDB's `TRY` gives. The whole batch first, so the ordinary
/// case costs nothing extra.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TryCall {
    pub inner: Arc<ScalarUDF>,
}

impl ScalarUDFImpl for TryCall {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(args)
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        self.inner.return_type(args)
    }
    fn return_field_from_args(
        &self,
        args: datafusion_expr::ReturnFieldArgs,
    ) -> Result<arrow::datatypes::FieldRef> {
        let f = self.inner.return_field_from_args(args)?;
        Ok(Arc::new(f.as_ref().clone().with_nullable(true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if let Ok(v) = self.inner.invoke_with_args(args.clone()) {
            return Ok(v);
        }
        let n = args.number_rows;
        let mut rows: Vec<ArrayRef> = Vec::with_capacity(n);
        for i in 0..n {
            let one = ScalarFunctionArgs {
                args: args
                    .args
                    .iter()
                    .map(|a| match a {
                        ColumnarValue::Array(x) => ColumnarValue::Array(x.slice(i, 1)),
                        s => s.clone(),
                    })
                    .collect(),
                number_rows: 1,
                ..args.clone()
            };
            let row = match self
                .inner
                .invoke_with_args(one)
                .and_then(|v| v.into_array(1))
            {
                Ok(v) => v,
                Err(_) => arrow::array::new_null_array(args.return_field.data_type(), 1),
            };
            rows.push(row);
        }
        let refs: Vec<&dyn Array> = rows.iter().map(|r| r.as_ref()).collect();
        if refs.is_empty() {
            return Ok(ColumnarValue::Array(arrow::array::new_empty_array(
                args.return_field.data_type(),
            )));
        }
        Ok(ColumnarValue::Array(arrow::compute::concat(&refs)?))
    }
}

/// `to_timestamp(seconds)`: TIMESTAMP WITH TIME ZONE in microseconds, UTC, as DuckDB has it, across
/// DuckDB's whole range. DataFusion's goes through nanoseconds and overflows past 2262. Anything
/// but a number goes to DataFusion's own.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToTimestamp {
    sig: Signature,
    inner: Arc<ScalarUDF>,
}

impl ToTimestamp {
    pub fn udf(inner: Arc<ScalarUDF>) -> Arc<ScalarUDF> {
        udf(Self {
            sig: Signature::user_defined(Volatility::Immutable),
            inner,
        })
    }
}

impl ScalarUDFImpl for ToTimestamp {
    fn name(&self) -> &str {
        "to_timestamp"
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [t] if t.is_integer() || t.is_null() => Ok(vec![DataType::Int64]),
            [t] if t.is_numeric() => Ok(vec![DataType::Float64]),
            _ => self.inner.coerce_types(args),
        }
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [DataType::Int64 | DataType::Float64] => Ok(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some("UTC".into()),
            )),
            _ => self.inner.return_type(args),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use arrow::array::TimestampMicrosecondBuilder;
        if args.args.len() != 1
            || !matches!(
                args.args[0].data_type(),
                DataType::Int64 | DataType::Float64
            )
        {
            return self.inner.invoke_with_args(args);
        }
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let mut b = TimestampMicrosecondBuilder::with_capacity(a.len());
        let out_of_range = |v: String| {
            exec_err!(
                "Conversion Error: Could not convert epoch seconds {v} to TIMESTAMP WITH TIME ZONE"
            )
        };
        for i in 0..a.len() {
            if a.is_null(i) {
                b.append_null();
                continue;
            }
            let us = match a.data_type() {
                DataType::Int64 => {
                    let v = a.as_primitive::<arrow::datatypes::Int64Type>().value(i);
                    match v.checked_mul(1_000_000) {
                        Some(us) => us,
                        None => return out_of_range(v.to_string()),
                    }
                }
                _ => {
                    let v = a.as_primitive::<arrow::datatypes::Float64Type>().value(i);
                    let us = (v * 1e6).round();
                    if !us.is_finite() || us.abs() >= 9.2e18 {
                        return out_of_range(v.to_string());
                    }
                    us as i64
                }
            };
            b.append_value(us);
        }
        let out: ArrayRef = Arc::new(b.finish().with_timezone("UTC"));
        scalar_out(scalar, out)
    }
}

/// DuckDB's `strftime` specifiers, which are not chrono's: `%f` is microseconds and `%g`
/// milliseconds. One it does not know is refused, as DuckDB refuses it.
fn strftime(t: NaiveDateTime, fmt: &str) -> Result<String> {
    const DAYS: [&str; 7] = [
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
        "Sunday",
    ];
    const MONTHS: [&str; 12] = [
        "January",
        "February",
        "March",
        "April",
        "May",
        "June",
        "July",
        "August",
        "September",
        "October",
        "November",
        "December",
    ];
    let mut out = String::new();
    let mut chars = fmt.chars();
    while let Some(c) = chars.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        let mut spec = chars.next();
        let bare = spec == Some('-');
        if bare {
            spec = chars.next();
        }
        let two = |n: u32| {
            if bare {
                n.to_string()
            } else {
                format!("{n:02}")
            }
        };
        let hour12 = if t.hour().is_multiple_of(12) {
            12
        } else {
            t.hour() % 12
        };
        let wd = t.weekday().num_days_from_monday() as usize;
        match spec {
            Some('Y') => out.push_str(&format!("{:04}", t.year())),
            Some('y') => out.push_str(&two((t.year().rem_euclid(100)) as u32)),
            Some('m') => out.push_str(&two(t.month())),
            Some('d') => out.push_str(&two(t.day())),
            Some('H') => out.push_str(&two(t.hour())),
            Some('I') => out.push_str(&two(hour12)),
            Some('M') => out.push_str(&two(t.minute())),
            Some('S') => out.push_str(&two(t.second())),
            Some('p') => out.push_str(if t.hour() < 12 { "AM" } else { "PM" }),
            Some('j') => out.push_str(&if bare {
                t.ordinal().to_string()
            } else {
                format!("{:03}", t.ordinal())
            }),
            Some('b') => out.push_str(&MONTHS[t.month0() as usize][..3]),
            Some('B') => out.push_str(MONTHS[t.month0() as usize]),
            Some('a') => out.push_str(&DAYS[wd][..3]),
            Some('A') => out.push_str(DAYS[wd]),
            Some('w') => out.push_str(&t.weekday().num_days_from_sunday().to_string()),
            Some('u') => out.push_str(&t.weekday().number_from_monday().to_string()),
            Some('f') => out.push_str(&format!("{:06}", t.nanosecond() / 1000)),
            Some('g') => out.push_str(&format!("{:03}", t.nanosecond() / 1_000_000)),
            Some('%') => out.push('%'),
            _ => {
                return exec_err!(
                    "Invalid Input Error: Failed to parse format specifier {fmt}: Unrecognized format for strftime/strptime: %{}",
                    spec.map(String::from).unwrap_or_default()
                );
            }
        }
    }
    Ok(out)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Strftime(Signature);

impl ScalarUDFImpl for Strftime {
    fn name(&self) -> &str {
        "strftime"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [t, f] if is_time(t) || t.is_null() => Ok(vec![t.clone(), coerce_text(f)]),
            _ => plan_err!("strftime takes a timestamp or date and a format"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let us = micros(&arrays[0])?;
        let us = us.as_primitive::<arrow::datatypes::TimestampMicrosecondType>();
        let fmt = cast(&arrays[1], &DataType::Utf8)?;
        let fmt = fmt.as_string::<i32>();
        let mut b = StringBuilder::new();
        for i in 0..us.len() {
            if us.is_null(i) || fmt.is_null(i) {
                b.append_null();
                continue;
            }
            match naive(us.value(i)) {
                Some(t) => b.append_value(strftime(t, fmt.value(i))?),
                None => b.append_null(),
            }
        }
        scalar_out(scalar, Arc::new(b.finish()))
    }
}

fn coerce_text(t: &DataType) -> DataType {
    if matches!(t, DataType::Utf8View | DataType::LargeUtf8) {
        t.clone()
    } else {
        DataType::Utf8
    }
}

/// Boundaries crossed between `a` and `b`, as DuckDB counts them: calendar months for month,
/// quarter and year, truncated units below a day, and whole weeks of days for week.
fn date_diff(part: &str, a: NaiveDateTime, b: NaiveDateTime, ua: i64, ub: i64) -> Result<i64> {
    let months = |t: NaiveDateTime| t.year() as i64 * 12 + t.month0() as i64;
    let floor = |u: i64, unit: i64| u.div_euclid(unit);
    Ok(match part.to_ascii_lowercase().trim_end_matches('s') {
        "year" | "yr" | "y" | "years" => b.year() as i64 - a.year() as i64,
        "quarter" => (months(b) / 3) - (months(a) / 3),
        "month" | "mon" => months(b) - months(a),
        "week" | "w" => (floor(ub, 86_400_000_000) - floor(ua, 86_400_000_000)) / 7,
        "day" | "d" | "dayofmonth" => floor(ub, 86_400_000_000) - floor(ua, 86_400_000_000),
        "hour" | "h" | "hr" => floor(ub, 3_600_000_000) - floor(ua, 3_600_000_000),
        "minute" | "min" | "m" => floor(ub, 60_000_000) - floor(ua, 60_000_000),
        "second" | "sec" | "s" => floor(ub, 1_000_000) - floor(ua, 1_000_000),
        "millisecond" | "ms" | "msec" => floor(ub, 1_000) - floor(ua, 1_000),
        "microsecond" | "us" | "usec" => match ub.checked_sub(ua) {
            Some(v) => v,
            None => {
                return Err(super::errors::overflow(format!(
                    "Overflow in date_diff of {ub} - {ua} microseconds"
                )));
            }
        },
        other => return exec_err!("date_diff: unit {other} is not supported here"),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DateDiff(Signature, Vec<String>);

impl ScalarUDFImpl for DateDiff {
    fn name(&self) -> &str {
        "date_diff"
    }
    fn aliases(&self) -> &[String] {
        &self.1
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [p, a, b] if (is_time(a) || a.is_null()) && (is_time(b) || b.is_null()) => {
                Ok(vec![coerce_text(p), a.clone(), b.clone()])
            }
            _ => plan_err!("date_diff takes a part and two timestamps or dates"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let part = cast(&arrays[0], &DataType::Utf8)?;
        let part = part.as_string::<i32>();
        let (a, b) = (micros(&arrays[1])?, micros(&arrays[2])?);
        let (a, b) = (
            a.as_primitive::<arrow::datatypes::TimestampMicrosecondType>(),
            b.as_primitive::<arrow::datatypes::TimestampMicrosecondType>(),
        );
        let mut out = Int64Builder::new();
        // A date past what microseconds or the calendar here hold is refused, not answered NULL.
        let past = || {
            datafusion_common::DataFusionError::Execution(
                "date_diff of a date or timestamp past 262143 years from 1 AD is not supported here"
                    .into(),
            )
        };
        for i in 0..a.len() {
            if part.is_null(i) || arrays[1].is_null(i) || arrays[2].is_null(i) {
                out.append_null();
                continue;
            }
            if a.is_null(i) || b.is_null(i) {
                return Err(past());
            }
            let (ua, ub) = (a.value(i), b.value(i));
            match (naive(ua), naive(ub)) {
                (Some(ta), Some(tb)) => out.append_value(date_diff(part.value(i), ta, tb, ua, ub)?),
                _ => return Err(past()),
            }
        }
        scalar_out(scalar, Arc::new(out.finish()))
    }
}

/// `regexp_extract(s, pattern[, group])`: the first match's group (0, the whole match, unless
/// given), `''` where nothing matches, NULL for a NULL string.
#[derive(Debug, PartialEq, Eq, Hash)]
struct RegexpExtract(Signature);

impl ScalarUDFImpl for RegexpExtract {
    fn name(&self) -> &str {
        "regexp_extract"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [s, p] => Ok(vec![coerce_text(s), coerce_text(p)]),
            [s, p, g] if g.is_integer() || g.is_null() => {
                Ok(vec![coerce_text(s), coerce_text(p), DataType::Int64])
            }
            _ => plan_err!("regexp_extract takes a string, a pattern and an optional group"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        constant("regexp_extract", "group index", &args.args[2..])?;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let s = cast(&arrays[0], &DataType::Utf8)?;
        let s = s.as_string::<i32>();
        let p = cast(&arrays[1], &DataType::Utf8)?;
        let p = p.as_string::<i32>();
        let g = arrays
            .get(2)
            .map(|g| cast(g, &DataType::Int64))
            .transpose()?;
        let mut cache: Option<(String, regex::Regex)> = None;
        let mut b = StringBuilder::new();
        for i in 0..s.len() {
            if s.is_null(i) || p.is_null(i) {
                b.append_null();
                continue;
            }
            let group = g
                .as_ref()
                .map(|g| g.as_primitive::<arrow::datatypes::Int64Type>())
                .map_or(Some(0), |g| (!g.is_null(i)).then(|| g.value(i)));
            // A NULL group index matches nothing.
            let Some(group) = group else {
                b.append_value("");
                continue;
            };
            let pat = p.value(i);
            if cache.as_ref().is_none_or(|(c, _)| c != pat) {
                let re = regex::Regex::new(pat).map_err(|e| {
                    datafusion_common::DataFusionError::Execution(format!("regexp_extract: {e}"))
                })?;
                cache = Some((pat.to_string(), re));
            }
            let re = &cache.as_ref().expect("compiled").1;
            let groups = re.captures_len() as i64 - 1;
            // A pattern without groups answers '' to any positive index.
            if group < 0 || (groups > 0 && group > groups) {
                return exec_err!(
                    "Invalid Input Error: Group index must be between 0 and {groups}"
                );
            }
            let found = re
                .captures(s.value(i))
                .and_then(|c| c.get(group.max(0) as usize).map(|m| m.as_str().to_string()));
            b.append_value(found.unwrap_or_default());
        }
        scalar_out(scalar, Arc::new(b.finish()))
    }
}

/// DuckDB takes a regexp's pattern, group and options as constants, and refuses a column.
fn constant(function: &str, what: &str, args: &[ColumnarValue]) -> Result<()> {
    if args.iter().any(|a| matches!(a, ColumnarValue::Array(_))) {
        return exec_err!("Binder Error: {function} {what} must be a constant");
    }
    Ok(())
}

/// DuckDB's replacement text, RE2's: `\0`-`\9` for groups, `\\` for a backslash, written to `out`
/// with `group` giving each group's text. `None` when it names a group the pattern lacks, which
/// DuckDB refuses with an error.
fn rewrite<'a>(
    out: &mut impl std::fmt::Write,
    repl: &str,
    groups: usize,
    group: impl Fn(usize) -> &'a str,
) -> Option<()> {
    let mut rest = repl;
    while let Some(at) = rest.find('\\') {
        out.write_str(&rest[..at]).ok()?;
        match rest.as_bytes().get(at + 1)? {
            b'\\' => out.write_char('\\').ok()?,
            d @ b'0'..=b'9' => {
                let n = usize::from(d - b'0');
                if n > groups {
                    return None;
                }
                out.write_str(group(n)).ok()?;
            }
            _ => return None,
        }
        rest = &rest[at + 2..];
    }
    out.write_str(rest).ok()
}

/// A compiled `regexp_replace` pattern.
struct Pattern {
    full: regex::Regex,
    /// `full` without its trailing `.*$`, where `.` stops at a newline: see [`head_of`].
    head: Option<regex::Regex>,
    locations: regex::CaptureLocations,
}

/// `pattern` without a trailing `.*$`, when it is that prefix followed by exactly that tail.
/// Resolving captures costs the regex engine every byte of the match, and most of a URL can be
/// this tail. The prefix has the same groups, and where no newline follows its match, the whole
/// pattern matches from the same start, with the same groups, through the end of the text.
fn head_of(pattern: &str, insensitive: bool) -> Option<&str> {
    let head = pattern.strip_suffix(".*$")?;
    let parse = |p: &str| {
        regex_syntax::ParserBuilder::new()
            .case_insensitive(insensitive)
            .build()
            .parse(p)
            .ok()
    };
    let joined = regex_syntax::hir::Hir::concat(vec![parse(head)?, parse(".*$")?]);
    (parse(pattern)? == joined).then_some(head)
}

impl Pattern {
    fn new(pattern: &str, insensitive: bool, dot_nl: bool) -> Result<Self> {
        let build = |p: &str| {
            regex::RegexBuilder::new(p)
                .case_insensitive(insensitive)
                .dot_matches_new_line(dot_nl)
                .build()
                .map_err(|e| {
                    datafusion_common::DataFusionError::Execution(format!("regexp_replace: {e}"))
                })
        };
        let full = build(pattern)?;
        let head = match head_of(pattern, insensitive).filter(|_| !dot_nl) {
            Some(head) => Some(build(head)?),
            None => None,
        };
        let locations = head.as_ref().unwrap_or(&full).capture_locations();
        Ok(Self {
            full,
            head,
            locations,
        })
    }

    /// Writes `src` to `out` with its first match, or every match if `global`, replaced.
    fn replace(
        &mut self,
        out: &mut impl std::fmt::Write,
        src: &str,
        repl: &str,
        global: bool,
    ) -> Result<()> {
        let groups = self.full.captures_len() - 1;
        let invalid = || {
            datafusion_common::DataFusionError::Execution(
                "Invalid Input Error: Invalid replacement string for regexp_replace".into(),
            )
        };
        let written = |_| datafusion_common::DataFusionError::Execution("string overflow".into());
        // A match of the head runs on through the tail, so it is the only one.
        if let Some(head) = &self.head
            && let Some(m) = head.captures_read(&mut self.locations, src)
        {
            if !src[m.end()..].contains('\n') {
                out.write_str(&src[..m.start()]).map_err(written)?;
                let locations = &self.locations;
                rewrite(out, repl, groups, |n| match n {
                    // `\0` is the whole match, the tail included.
                    0 => &src[m.start()..],
                    _ => locations.get(n).map_or("", |(a, b)| &src[a..b]),
                })
                .ok_or_else(invalid)?;
                return Ok(());
            }
        } else if self.head.is_some() {
            return out.write_str(src).map_err(written);
        }
        let mut last = 0;
        if global {
            for caps in self.full.captures_iter(src) {
                let m = caps.get(0).expect("whole match");
                out.write_str(&src[last..m.start()]).map_err(written)?;
                rewrite(out, repl, groups, |n| {
                    caps.get(n).map_or("", |m| m.as_str())
                })
                .ok_or_else(invalid)?;
                last = m.end();
            }
        } else {
            // With a head, `locations` is sized for it: the same groups.
            if let Some(m) = self.full.captures_read(&mut self.locations, src) {
                out.write_str(&src[..m.start()]).map_err(written)?;
                let locations = &self.locations;
                rewrite(out, repl, groups, |n| {
                    locations.get(n).map_or("", |(a, b)| &src[a..b])
                })
                .ok_or_else(invalid)?;
                last = m.end();
            }
        }
        out.write_str(&src[last..]).map_err(written)
    }
}

/// `regexp_replace(s, pattern, replacement[, options])` as DuckDB does it: the first match only
/// unless `g`, `i` for case, `l` for a literal pattern, and a rewrite naming a missing group an
/// error. `s` lets `.` match a newline and `m`, `n` or `p` stop it; the last of a pair wins.
#[derive(Debug, PartialEq, Eq, Hash)]
struct RegexpReplace(Signature);

impl ScalarUDFImpl for RegexpReplace {
    fn name(&self) -> &str {
        "regexp_replace"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args.len() {
            3 | 4 => Ok(args.iter().map(coerce_text).collect()),
            _ => plan_err!("regexp_replace takes a string, a pattern, a replacement and options"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        constant("regexp_replace", "options", &args.args[3..])?;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let text: Vec<ArrayRef> = arrays
            .iter()
            .map(|a| cast(a, &DataType::Utf8))
            .collect::<std::result::Result<_, _>>()?;
        let col = |i: usize| text.get(i).map(|a| a.as_string::<i32>());
        let (s, p, r, o) = (
            col(0).expect("s"),
            col(1).expect("p"),
            col(2).expect("r"),
            col(3),
        );
        let mut cache: Option<(String, String, Pattern)> = None;
        let mut b = StringBuilder::new();
        for i in 0..s.len() {
            if s.is_null(i) || p.is_null(i) || r.is_null(i) || o.is_some_and(|o| o.is_null(i)) {
                b.append_null();
                continue;
            }
            let opts = o.map_or("", |o| o.value(i));
            let (mut insensitive, mut dot_nl) = (false, false);
            for c in opts.chars() {
                match c {
                    'c' => insensitive = false,
                    'i' => insensitive = true,
                    's' => dot_nl = true,
                    'm' | 'n' | 'p' => dot_nl = false,
                    'l' | 'g' | ' ' | '\t' | '\n' => {}
                    bad => {
                        return exec_err!(
                            "Invalid Input Error: Option '{bad}' is not a valid regexp_replace option"
                        );
                    }
                }
            }
            let (pat, global) = (p.value(i), opts.contains('g'));
            let literal = opts.contains('l');
            if cache
                .as_ref()
                .is_none_or(|(cp, co, _)| cp != pat || co != opts)
            {
                let escaped;
                let pat = if literal {
                    escaped = regex::escape(pat);
                    escaped.as_str()
                } else {
                    pat
                };
                let compiled = Pattern::new(pat, insensitive, dot_nl)?;
                cache = Some((p.value(i).to_string(), opts.to_string(), compiled));
            }
            let compiled = &mut cache.as_mut().expect("compiled").2;
            // The row is written into the builder as it is built, and ended by the empty value.
            compiled.replace(&mut b, s.value(i), r.value(i), global)?;
            b.append_value("");
        }
        scalar_out(scalar, Arc::new(b.finish()))
    }
}

/// `round(x, n)` of a DOUBLE as DuckDB rounds it: half away from zero on the stored value, so a
/// product that lands on a midpoint in floating point but sits below it exactly (`2.675`) rounds
/// down; a precision past 22 keeps `x`, and one below -308 gives zero. DataFusion multiplies by
/// `10^n` and divides back, which is NaN once `10^n` overflows. Anything but a DOUBLE with a
/// precision goes to DataFusion's own.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct RoundDouble {
    inner: Arc<ScalarUDF>,
}

impl RoundDouble {
    pub fn udf(inner: Arc<ScalarUDF>) -> Arc<ScalarUDF> {
        udf(Self { inner })
    }
}

/// `x` rounded to `places` decimals, half away from zero as DuckDB does.
fn round_double(x: f64, places: i64) -> f64 {
    if !x.is_finite() || x == 0.0 || places > 22 {
        return x;
    }
    if places < -308 {
        return 0.0f64.copysign(x);
    }
    if places <= 0 {
        let factor = 10f64.powi((-places) as i32);
        if !factor.is_finite() {
            return 0.0f64.copysign(x);
        }
        let r = (x / factor).round() * factor;
        return if r == 0.0 { 0.0f64.copysign(x) } else { r };
    }
    let factor = 10f64.powi(places as i32);
    let s = x * factor;
    if !s.is_finite() || s.abs() >= 4.5e15 {
        return x;
    }
    let frac = s.abs().fract();
    let k = s.abs().trunc();
    let up = if (frac - 0.5).abs() > 1e-6 {
        frac > 0.5
    } else {
        // Near a midpoint the product may have been rounded onto it: read the stored value's
        // exact digits instead. Rust prints a float's exact decimal expansion.
        let text = format!("{:.1100}", x.abs());
        let (_, fraction) = text.split_once('.').unwrap_or((&text, ""));
        let digits = fraction.as_bytes();
        let at = places as usize;
        // Half or more of the unit in the last place kept rounds away from zero.
        digits.get(at).is_some_and(|d| *d >= b'5')
    };
    let r = (k + if up { 1.0 } else { 0.0 }) / factor;
    r.copysign(x)
}

impl RoundDouble {
    /// `round(i, n)` of an integer with a negative `n`: rounded half away from zero in 128 bits,
    /// and an error where the answer is past the type (`round(9223372036854775807::BIGINT, -19)`
    /// is 10^19), where DataFusion's `10^19` wraps and the answer is `0`.
    fn round_integer(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let kind = args.args[0].data_type();
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let places = cast(&arrays[1], &DataType::Int64)?;
        let places = places.as_primitive::<arrow::datatypes::Int64Type>();
        if !places.iter().any(|p| p.is_some_and(|p| p < 0))
            || !arrays[0].data_type().is_signed_integer()
        {
            return self.inner.invoke_with_args(args);
        }
        let x = cast(&arrays[0], &DataType::Int64)?;
        let x = x.as_primitive::<arrow::datatypes::Int64Type>();
        let (lo, hi) = match kind {
            DataType::Int8 => (i128::from(i8::MIN), i128::from(i8::MAX)),
            DataType::Int16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
            DataType::Int32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
            _ => (i128::from(i64::MIN), i128::from(i64::MAX)),
        };
        let mut out = arrow::array::Int64Builder::with_capacity(x.len());
        for i in 0..x.len() {
            if x.is_null(i) || places.is_null(i) {
                out.append_null();
                continue;
            }
            let (v, n) = (i128::from(x.value(i)), places.value(i));
            if n >= 0 {
                out.append_value(x.value(i));
                continue;
            }
            // 10^n of more than 19 digits is past every integer: a value rounds to 0 (or to 10^n,
            // when it is past half of it, which no 64-bit value is).
            let unit = u32::try_from(n.unsigned_abs())
                .ok()
                .and_then(|n| 10i128.checked_pow(n));
            let r = match unit {
                None => 0,
                Some(unit) => {
                    let (q, rem) = (v / unit, v % unit);
                    let q = if rem.abs() * 2 >= unit {
                        q + v.signum()
                    } else {
                        q
                    };
                    q * unit
                }
            };
            if r < lo || r > hi {
                return Err(super::errors::overflow(format!(
                    "Overflow rounding {v} to {n} places"
                )));
            }
            out.append_value(r as i64);
        }
        let out = cast(&out.finish(), &kind)?;
        scalar_out(scalar, out)
    }
}

impl ScalarUDFImpl for RoundDouble {
    fn name(&self) -> &str {
        "round"
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(args)
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        self.inner.return_type(args)
    }
    fn return_field_from_args(
        &self,
        args: datafusion_expr::ReturnFieldArgs,
    ) -> Result<arrow::datatypes::FieldRef> {
        self.inner.return_field_from_args(args)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() == 2 && args.args[0].data_type().is_integer() {
            return self.round_integer(args);
        }
        if args.args.len() != 2 || args.args[0].data_type() != DataType::Float64 {
            return self.inner.invoke_with_args(args);
        }
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let x = arrays[0].as_primitive::<arrow::datatypes::Float64Type>();
        let places = cast(&arrays[1], &DataType::Int64)?;
        let places = places.as_primitive::<arrow::datatypes::Int64Type>();
        let out: arrow::array::Float64Array = (0..x.len())
            .map(|i| {
                (!x.is_null(i) && !places.is_null(i))
                    .then(|| round_double(x.value(i), places.value(i)))
            })
            .collect();
        scalar_out(scalar, Arc::new(out))
    }
}

/// `overlay(s PLACING r FROM n FOR k)`: a negative `k` is as if none were written, the length of
/// `r`, where DataFusion counts it as it stands and keeps all of `s`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Overlay {
    inner: Arc<ScalarUDF>,
}

impl Overlay {
    pub fn udf(inner: Arc<ScalarUDF>) -> Arc<ScalarUDF> {
        udf(Self { inner })
    }
}

impl ScalarUDFImpl for Overlay {
    fn name(&self) -> &str {
        "overlay"
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(args)
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        self.inner.return_type(args)
    }
    fn return_field_from_args(
        &self,
        args: datafusion_expr::ReturnFieldArgs,
    ) -> Result<arrow::datatypes::FieldRef> {
        self.inner.return_field_from_args(args)
    }
    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 4 {
            return self.inner.invoke_with_args(args);
        }
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let kind = arrays[3].data_type().clone();
        let count = cast(&arrays[3], &DataType::Int64)?;
        let count = count.as_primitive::<arrow::datatypes::Int64Type>();
        if !count.iter().any(|k| k.is_some_and(|k| k < 0)) {
            return self.inner.invoke_with_args(args);
        }
        let replacement = cast(&arrays[1], &DataType::Utf8)?;
        let replacement = replacement.as_string::<i32>();
        let fixed: arrow::array::Int64Array = (0..count.len())
            .map(|i| match count.is_null(i) {
                true => None,
                false if count.value(i) >= 0 => Some(count.value(i)),
                false if replacement.is_null(i) => None,
                false => Some(replacement.value(i).chars().count() as i64),
            })
            .collect();
        let fixed = cast(&fixed, &kind)?;
        let mut rest = arrays;
        rest[3] = fixed;
        args.args = rest.into_iter().map(ColumnarValue::Array).collect();
        let out = self.inner.invoke_with_args(args)?;
        match (scalar, out) {
            (true, ColumnarValue::Array(a)) => {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&a, 0)?))
            }
            (_, out) => Ok(out),
        }
    }
}

/// `reverse(s)`: the grapheme clusters of `s` in reverse order, as DuckDB's does, where DataFusion
/// reverses the code points and leaves a combining mark or an emoji sequence on the wrong base.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Reverse {
    inner: Arc<ScalarUDF>,
}

impl Reverse {
    pub fn udf(inner: Arc<ScalarUDF>) -> Arc<ScalarUDF> {
        udf(Self { inner })
    }
}

fn reverse_clusters(s: &str) -> String {
    use unicode_segmentation::UnicodeSegmentation;
    s.graphemes(true).rev().collect()
}

impl ScalarUDFImpl for Reverse {
    fn name(&self) -> &str {
        "reverse"
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(args)
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        self.inner.return_type(args)
    }
    fn return_field_from_args(
        &self,
        args: datafusion_expr::ReturnFieldArgs,
    ) -> Result<arrow::datatypes::FieldRef> {
        self.inner.return_field_from_args(args)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [a] = args.args.as_slice() else {
            return self.inner.invoke_with_args(args);
        };
        let kind = a.data_type();
        if !matches!(
            kind,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            return self.inner.invoke_with_args(args);
        }
        let scalar = matches!(a, ColumnarValue::Scalar(_));
        let array = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let text = cast(&array, &DataType::Utf8)?;
        let out: arrow::array::StringArray = text
            .as_string::<i32>()
            .iter()
            .map(|s| s.map(reverse_clusters))
            .collect();
        scalar_out(scalar, cast(&out, &kind)?)
    }
}

/// `array_length(l, dim)`: a `dim` below 1 or past the nesting of `l` is an error, where
/// DataFusion answers NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ArrayLength {
    inner: Arc<ScalarUDF>,
}

impl ArrayLength {
    pub fn udf(inner: Arc<ScalarUDF>) -> Arc<ScalarUDF> {
        udf(Self { inner })
    }
}

/// How many lists deep `t` goes.
fn list_depth(t: &DataType) -> i64 {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            1 + list_depth(f.data_type())
        }
        _ => 0,
    }
}

impl ScalarUDFImpl for ArrayLength {
    fn name(&self) -> &str {
        "array_length"
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(args)
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        self.inner.return_type(args)
    }
    fn return_field_from_args(
        &self,
        args: datafusion_expr::ReturnFieldArgs,
    ) -> Result<arrow::datatypes::FieldRef> {
        self.inner.return_field_from_args(args)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() == 2 {
            let depth = list_depth(&args.args[0].data_type());
            let dims = ColumnarValue::values_to_arrays(&args.args[1..])?.remove(0);
            let dims = cast(&dims, &DataType::Int64)?;
            for d in dims
                .as_primitive::<arrow::datatypes::Int64Type>()
                .iter()
                .flatten()
            {
                if d < 1 || d > depth {
                    return exec_err!(
                        "Out of Range Error: array_length dimension '{d}' out of range (min: '1', max: '{depth}')"
                    );
                }
            }
        }
        self.inner.invoke_with_args(args)
    }
}

/// `split_part(s, d, n)`: an empty `d` splits between characters, so part `n` is the `n`th
/// character; DataFusion finds no delimiter and keeps the whole string.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SplitPart {
    inner: Arc<ScalarUDF>,
}

impl SplitPart {
    pub fn udf(inner: Arc<ScalarUDF>) -> Arc<ScalarUDF> {
        udf(Self { inner })
    }
}

impl ScalarUDFImpl for SplitPart {
    fn name(&self) -> &str {
        "split_part"
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(args)
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        self.inner.return_type(args)
    }
    fn return_field_from_args(
        &self,
        args: datafusion_expr::ReturnFieldArgs,
    ) -> Result<arrow::datatypes::FieldRef> {
        self.inner.return_field_from_args(args)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 3 {
            return self.inner.invoke_with_args(args);
        }
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let delim = cast(&arrays[1], &DataType::Utf8)?;
        let delim = delim.as_string::<i32>();
        if !delim.iter().any(|d| d == Some("")) {
            return self.inner.invoke_with_args(args);
        }
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let text = cast(&arrays[0], &DataType::Utf8)?;
        let text = text.as_string::<i32>();
        let n = cast(&arrays[2], &DataType::Int64)?;
        let n = n.as_primitive::<arrow::datatypes::Int64Type>();
        let kind = args.return_field.data_type().clone();
        let found = match self.inner.invoke_with_args(args)? {
            ColumnarValue::Array(a) => a,
            ColumnarValue::Scalar(s) => s.to_array_of_size(text.len())?,
        };
        let found = cast(&found, &DataType::Utf8)?;
        let found = found.as_string::<i32>();
        let mut b = StringBuilder::new();
        for i in 0..text.len() {
            if delim.is_null(i) || text.is_null(i) || n.is_null(i) || !delim.value(i).is_empty() {
                b.append_option(found.is_valid(i).then(|| found.value(i)));
                continue;
            }
            let part = usize::try_from(n.value(i))
                .ok()
                .filter(|n| *n >= 1)
                .and_then(|n| text.value(i).chars().nth(n - 1));
            b.append_value(part.map(String::from).unwrap_or_default());
        }
        let out = cast(&b.finish(), &kind)?;
        scalar_out(scalar, out)
    }
}

/// `sign(x)`: -1, 0 or 1 as a TINYINT, whatever the numeric type.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Sign(Signature);

impl ScalarUDFImpl for Sign {
    fn name(&self) -> &str {
        "sign"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [t] if t.is_numeric() || t.is_null() => Ok(vec![DataType::Float64]),
            _ => plan_err!("sign takes a number"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let a = a.as_primitive::<arrow::datatypes::Float64Type>();
        let mut b = Int8Builder::new();
        for i in 0..a.len() {
            if a.is_null(i) {
                b.append_null();
            } else {
                let v = a.value(i);
                b.append_value(if v > 0.0 {
                    1
                } else if v < 0.0 {
                    -1
                } else {
                    0
                });
            }
        }
        scalar_out(scalar, Arc::new(b.finish()))
    }
}

/// `substr` / `substring` as DuckDB counts it. A negative start counts back from the end, a start
/// short of the first character shortens a written length, and a negative length runs backwards.
/// Arrow's substr does none of those: `substr('10', -3, 2)` came back empty.
fn duck_substr(s: &str, mut start: i64, len: Option<i64>) -> String {
    let chars: Vec<char> = s.chars().collect();
    let n = chars.len() as i64;
    if start < 0 {
        start = n + start + 1;
    }
    let Some(mut len) = len else {
        if start < 1 {
            start = 1;
        }
        if start > n {
            return String::new();
        }
        return chars[(start as usize) - 1..].iter().collect();
    };
    if start < 1 {
        len = len.saturating_sub(1i64.saturating_sub(start));
        start = 1;
    }
    if len < 0 {
        let end = start;
        let begin = (start.saturating_add(len)).max(1);
        if end <= begin || begin > n {
            return String::new();
        }
        let end = end.min(n + 1);
        return chars[(begin as usize) - 1..(end as usize) - 1]
            .iter()
            .collect();
    }
    if len == 0 || start > n {
        return String::new();
    }
    let from = (start as usize) - 1;
    let take = (len as usize).min(chars.len() - from);
    chars[from..from + take].iter().collect()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Substr(Signature);

impl ScalarUDFImpl for Substr {
    fn name(&self) -> &str {
        "burrmill_substr"
    }
    fn aliases(&self) -> &[String] {
        &[]
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        let int = |t: &DataType| {
            if t.is_integer() || matches!(t, DataType::Decimal128(_, 0) | DataType::Null) {
                Ok(DataType::Int64)
            } else {
                plan_err!("substr start and length are integers, not {t}")
            }
        };
        match args {
            [s, start] => Ok(vec![coerce_text(s), int(start)?]),
            [s, start, len] => Ok(vec![coerce_text(s), int(start)?, int(len)?]),
            _ => plan_err!("substr takes a string, a start, and an optional length"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let s = cast(&arrays[0], &DataType::Utf8)?;
        let s = s.as_string::<i32>();
        let start = arrays[1].as_primitive::<arrow::datatypes::Int64Type>();
        let len = arrays
            .get(2)
            .map(|a| a.as_primitive::<arrow::datatypes::Int64Type>());
        // DuckDB keeps both within 32 bits, so its length arithmetic cannot overflow 64.
        let range = |what: &str, v: i64| {
            if v > 4_294_967_295 {
                exec_err!(
                    "Out of Range Error: Substring {what} outside of supported range (> 4294967295)"
                )
            } else if v < -4_294_967_296 {
                exec_err!(
                    "Out of Range Error: Substring {what} outside of supported range (< -4294967296)"
                )
            } else {
                Ok(())
            }
        };
        let mut b = StringBuilder::new();
        for i in 0..s.len() {
            if !start.is_null(i) {
                range("offset", start.value(i))?;
            }
            if let Some(len) = len
                && !len.is_null(i)
            {
                range("length", len.value(i))?;
            }
            let Some(len) = len else {
                if s.is_null(i) || start.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(duck_substr(s.value(i), start.value(i), None));
                }
                continue;
            };
            if s.is_null(i) || start.is_null(i) || len.is_null(i) {
                b.append_null();
            } else {
                b.append_value(duck_substr(s.value(i), start.value(i), Some(len.value(i))));
            }
        }
        scalar_out(scalar, Arc::new(b.finish()))
    }
}

/// `concat_ws(sep, a, b, ...)` as DuckDB joins it: a NULL separator is NULL, a NULL argument or list
/// element is left out, and a list argument contributes its elements, so `concat_ws(',', ['a', 'b'],
/// 'c')` is `a,b,c` and an empty list contributes nothing. DataFusion's prints a list as `[a, b]`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ConcatWs(Signature);

impl ScalarUDFImpl for ConcatWs {
    fn name(&self) -> &str {
        "concat_ws"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        if args.len() < 2 {
            return plan_err!("concat_ws takes a separator and at least one value");
        }
        if let Some(t) = args.iter().find(|t| {
            matches!(t,
                DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _)
                    if matches!(f.data_type(),
                        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)))
        }) {
            return plan_err!("Binder Error: concat_ws does not take nested lists, as in {t}");
        }
        let item = Arc::new(Field::new("item", DataType::Utf8, true));
        Ok(args
            .iter()
            .enumerate()
            .map(|(i, t)| match t {
                DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)
                    if i > 0 =>
                {
                    DataType::List(item.clone())
                }
                _ => DataType::Utf8,
            })
            .collect())
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let sep = arrays[0].as_string::<i32>();
        let mut b = StringBuilder::new();
        for row in 0..sep.len() {
            if sep.is_null(row) {
                b.append_null();
                continue;
            }
            let mut parts: Vec<String> = Vec::new();
            for a in &arrays[1..] {
                if a.is_null(row) {
                    continue;
                }
                match a.data_type() {
                    DataType::List(_) => {
                        let inner = a.as_list::<i32>().value(row);
                        let inner = inner.as_string::<i32>();
                        parts.extend(
                            (0..inner.len())
                                .filter(|&k| !inner.is_null(k))
                                .map(|k| inner.value(k).to_string()),
                        );
                    }
                    _ => parts.push(a.as_string::<i32>().value(row).to_string()),
                }
            }
            b.append_value(parts.join(sep.value(row)));
        }
        scalar_out(scalar, Arc::new(b.finish()))
    }
}

/// `string_split(s, delim)`: an empty delimiter splits into characters (an empty string stays one
/// empty piece), and a NULL delimiter is the string unchanged, as one element.
#[derive(Debug, PartialEq, Eq, Hash)]
struct StringSplit(Signature, Vec<String>);

impl ScalarUDFImpl for StringSplit {
    fn name(&self) -> &str {
        "string_split"
    }
    fn aliases(&self) -> &[String] {
        &self.1
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [s, d] if s.is_null() || is_text(s) => Ok(vec![coerce_text(s), coerce_text(d)]),
            _ => plan_err!("string_split takes a string and a delimiter"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::List(Arc::new(Field::new(
            "item",
            DataType::Utf8,
            true,
        ))))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let s = cast(&arrays[0], &DataType::Utf8)?;
        let d = cast(&arrays[1], &DataType::Utf8)?;
        let s = s.as_string::<i32>();
        let d = d.as_string::<i32>();
        let mut lists = ListBuilder::new(StringBuilder::new());
        for i in 0..s.len() {
            if s.is_null(i) {
                lists.append(false);
                continue;
            }
            let s = s.value(i);
            if d.is_null(i) {
                lists.values().append_value(s);
            } else {
                let delim = d.value(i);
                if delim.is_empty() {
                    if s.is_empty() {
                        lists.values().append_value("");
                    } else {
                        for c in s.chars() {
                            let mut buf = [0u8; 4];
                            lists.values().append_value(c.encode_utf8(&mut buf));
                        }
                    }
                } else {
                    for part in s.split(delim) {
                        lists.values().append_value(part);
                    }
                }
            }
            lists.append(true);
        }
        scalar_out(scalar, Arc::new(lists.finish()))
    }
}

fn is_text(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    // Each as DuckDB 1.5 printed it (`duck-eval`).
    #[test]
    fn formats_and_differences_as_duckdb() {
        let t = NaiveDateTime::parse_from_str("2024-03-05 07:08:09.123", "%Y-%m-%d %H:%M:%S%.f")
            .unwrap();
        assert_eq!(
            strftime(
                t,
                "%Y-%m-%d %H:%M:%S|%b %d|%a|%j|%y|%I %p|%-d|%A %B|%f|%g|%%"
            )
            .unwrap(),
            "2024-03-05 07:08:09|Mar 05|Tue|065|24|07 AM|5|Tuesday March|123000|123|%"
        );
        assert!(strftime(t, "%e").is_err());
        let us = |s: &str| {
            NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
                .unwrap()
                .and_utc()
                .timestamp_micros()
        };
        let d = |p: &str, a: &str, b: &str| {
            date_diff(
                p,
                naive(us(a)).unwrap(),
                naive(us(b)).unwrap(),
                us(a),
                us(b),
            )
            .unwrap()
        };
        assert_eq!(d("day", "2024-01-01 23:00:00", "2024-01-02 01:00:00"), 1);
        assert_eq!(d("hour", "2024-01-01 23:59:00", "2024-01-02 00:01:00"), 1);
        assert_eq!(d("month", "2024-01-31 00:00:00", "2024-02-01 00:00:00"), 1);
        assert_eq!(d("year", "2023-12-31 00:00:00", "2024-01-01 00:00:00"), 1);
        assert_eq!(d("day", "2024-01-05 00:00:00", "2024-01-01 00:00:00"), -4);
        assert_eq!(d("minute", "2024-01-01 00:00:59", "2024-01-01 00:01:00"), 1);
        assert_eq!(
            d("quarter", "2024-03-31 00:00:00", "2024-04-01 00:00:00"),
            1
        );
        assert_eq!(d("week", "2024-01-06 00:00:00", "2024-01-08 00:00:00"), 0);
        assert_eq!(
            d("second", "2024-01-01 00:00:00.9", "2024-01-01 00:00:01.1"),
            1
        );
        assert_eq!(
            timestamp_text(1_704_067_200 * 1_000_000, true).unwrap(),
            "2024-01-01 00:00:00+00"
        );
        let replaced = |pattern: &str, src: &str, repl: &str| {
            let mut out = String::new();
            let mut p = Pattern::new(pattern, false, false).unwrap();
            p.replace(&mut out, src, repl, false).ok().map(|()| out)
        };
        assert_eq!(replaced("^s", "swap", "\\2-\\1"), None);
        assert_eq!(
            replaced("(b)", "abc", "\\1\\1[\\0]\\\\").as_deref(),
            Some("abb[b]\\c")
        );
        // Only a pattern that is its prefix followed by `.*$` is matched by the prefix.
        assert_eq!(head_of("^a(b)/.*$", false), Some("^a(b)/"));
        for whole in [
            "a|b.*$", "a\\.*$", "(?m)a.*$", "(?s)a.*$", "(a.*$)", "a.*?$",
        ] {
            assert_eq!(head_of(whole, false), None, "{whole}");
        }
        assert_eq!(
            timestamp_text(1_704_067_200 * 1_000_000 + 500_000, true).unwrap(),
            "2024-01-01 00:00:00.5+00"
        );
        assert_eq!(
            timestamp_text(1_704_071_523 * 1_000_000 + 120, false).unwrap(),
            "2024-01-01 01:12:03.00012"
        );
        // Negative start counts from the end; a start before the first character shortens the
        // length; a negative length runs backwards. Measured with duck-eval.
        assert_eq!(duck_substr("abcdef", -1, Some(1)), "f");
        assert_eq!(duck_substr("abcdef", -3, Some(2)), "de");
        assert_eq!(duck_substr("abcdef", -10, Some(4)), "");
        assert_eq!(duck_substr("abcdef", -2, None), "ef");
        assert_eq!(duck_substr("ab", -3, Some(2)), "a");
        assert_eq!(duck_substr("10", -3, Some(2)), "1");
        assert_eq!(duck_substr("010", -3, Some(2)), "01");
        assert_eq!(duck_substr("abc", 0, Some(2)), "a");
        assert_eq!(duck_substr("abc", 0, None), "abc");
        assert_eq!(duck_substr("abcdef", -10, None), "abcdef");
        assert_eq!(duck_substr("abcdef", 5, Some(-3)), "bcd");
        assert_eq!(duck_substr("abcdef", 1, Some(-1)), "");
        assert_eq!(duck_substr("abcdef", 6, Some(-10)), "abcde");
        assert_eq!(duck_substr("abcdef", -2, Some(-2)), "cd");
        assert_eq!(duck_substr("abc", -1, Some(-1)), "b");
        assert_eq!(duck_substr("abc", 0, Some(-1)), "");
        assert_eq!(duck_substr("naïve", -2, Some(2)), "ve");
        assert_eq!(duck_substr("ééé", 0, Some(2)), "é");
        assert_eq!(duck_substr("ab", 5, Some(2)), "");
    }

    #[test]
    fn regex_rewrites_name_a_missing_group_as_an_error() {
        let rewritten = |repl: &str| {
            let mut out = String::new();
            rewrite(&mut out, repl, 1, |_| "b").map(|()| out)
        };
        assert_eq!(rewritten("[\\1]").as_deref(), Some("[b]"));
        assert_eq!(rewritten("\\3Y"), None);
    }

    #[test]
    fn a_column_is_not_a_constant() {
        let col: ArrayRef = Arc::new(Int64Builder::new().finish());
        assert!(constant("f", "x", &[ColumnarValue::Array(col)]).is_err());
        assert!(
            constant(
                "f",
                "x",
                &[ColumnarValue::Scalar(ScalarValue::Int64(Some(1)))]
            )
            .is_ok()
        );
    }
}
