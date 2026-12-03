//! Answers compared by value, not by spelling (#496). DuckDB's answers were frozen through `rows`
//! while it was still in the workspace, and Burrmill's are read back through it, so a column name,
//! a decimal's scale or a numeric type that changes and keeps the value is not a difference.
//!
//! Each cell is JSON: `null`, a boolean, a list, or a string with a kind prefix. `n:` an exact
//! number with trailing zeros removed, `f:` a float, `s:` text, `b:` bytes as hex, `d:` days since
//! the epoch, `t:` a timestamp in UTC nanoseconds, `T:` a time of day in nanoseconds, `D:` a
//! duration in nanoseconds, `i:` an interval as months, days and nanoseconds. Structs are lists by
//! position, maps lists of pairs.
//!
//! The fixtures change only through `BURRMILL_BLESS=1`. Shared with `burrmill-bench`'s `tpch` by
//! `#[path]`.

#![allow(dead_code)]

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{
    DataType, Date64Type, Decimal128Type, Decimal256Type, DurationMicrosecondType,
    DurationMillisecondType, DurationNanosecondType, DurationSecondType, Float16Type, Float32Type,
    Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, IntervalDayTimeType,
    IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use serde_json::{Value, json};

/// Every row of `batches`, each a list of cells by position.
pub fn rows(batches: &[RecordBatch]) -> Vec<Value> {
    let mut out = Vec::new();
    for b in batches {
        let cols: Vec<ArrayRef> = b.columns().iter().map(plain).collect();
        for i in 0..b.num_rows() {
            out.push(Value::Array(cols.iter().map(|c| cell(c, i)).collect()));
        }
    }
    out
}

fn plain(a: &ArrayRef) -> ArrayRef {
    match a.data_type() {
        DataType::Dictionary(_, v) => arrow::compute::cast(a, v).expect("dictionary values"),
        DataType::RunEndEncoded(_, v) => {
            arrow::compute::cast(a, v.data_type()).expect("run-end values")
        }
        _ => a.clone(),
    }
}

fn cell(a: &ArrayRef, i: usize) -> Value {
    if a.is_null(i) {
        return Value::Null;
    }
    let n = |v: String| Value::String(format!("n:{v}"));
    let nanos = |v: i128, per: i128| v * per;
    match a.data_type() {
        DataType::Null => Value::Null,
        DataType::Boolean => Value::Bool(a.as_boolean().value(i)),
        DataType::Int8 => n(a.as_primitive::<Int8Type>().value(i).to_string()),
        DataType::Int16 => n(a.as_primitive::<Int16Type>().value(i).to_string()),
        DataType::Int32 => n(a.as_primitive::<Int32Type>().value(i).to_string()),
        DataType::Int64 => n(a.as_primitive::<Int64Type>().value(i).to_string()),
        DataType::UInt8 => n(a.as_primitive::<UInt8Type>().value(i).to_string()),
        DataType::UInt16 => n(a.as_primitive::<UInt16Type>().value(i).to_string()),
        DataType::UInt32 => n(a.as_primitive::<UInt32Type>().value(i).to_string()),
        DataType::UInt64 => n(a.as_primitive::<UInt64Type>().value(i).to_string()),
        DataType::Float16 => float(a.as_primitive::<Float16Type>().value(i).to_f64()),
        DataType::Float32 => float(a.as_primitive::<Float32Type>().value(i) as f64),
        DataType::Float64 => float(a.as_primitive::<Float64Type>().value(i)),
        DataType::Decimal128(_, s) => n(exact(
            &a.as_primitive::<Decimal128Type>().value(i).to_string(),
            *s,
        )),
        DataType::Decimal256(_, s) => n(exact(
            &a.as_primitive::<Decimal256Type>().value(i).to_string(),
            *s,
        )),
        DataType::Utf8 => text(a.as_string::<i32>().value(i)),
        DataType::LargeUtf8 => text(a.as_string::<i64>().value(i)),
        DataType::Utf8View => text(a.as_string_view().value(i)),
        DataType::Binary => bytes(a.as_binary::<i32>().value(i)),
        DataType::LargeBinary => bytes(a.as_binary::<i64>().value(i)),
        DataType::BinaryView => bytes(a.as_binary_view().value(i)),
        DataType::FixedSizeBinary(_) => bytes(a.as_fixed_size_binary().value(i)),
        DataType::Date32 => json!(format!(
            "d:{}",
            a.as_primitive::<arrow::datatypes::Date32Type>().value(i)
        )),
        DataType::Date64 => json!(format!(
            "d:{}",
            a.as_primitive::<Date64Type>()
                .value(i)
                .div_euclid(86_400_000)
        )),
        DataType::Timestamp(unit, _) => {
            let v = match unit {
                TimeUnit::Second => nanos(
                    a.as_primitive::<TimestampSecondType>().value(i) as i128,
                    1_000_000_000,
                ),
                TimeUnit::Millisecond => nanos(
                    a.as_primitive::<TimestampMillisecondType>().value(i) as i128,
                    1_000_000,
                ),
                TimeUnit::Microsecond => nanos(
                    a.as_primitive::<TimestampMicrosecondType>().value(i) as i128,
                    1_000,
                ),
                TimeUnit::Nanosecond => {
                    a.as_primitive::<TimestampNanosecondType>().value(i) as i128
                }
            };
            json!(format!("t:{v}"))
        }
        DataType::Time32(unit) => {
            let v = match unit {
                TimeUnit::Second => nanos(
                    a.as_primitive::<Time32SecondType>().value(i) as i128,
                    1_000_000_000,
                ),
                _ => nanos(
                    a.as_primitive::<Time32MillisecondType>().value(i) as i128,
                    1_000_000,
                ),
            };
            json!(format!("T:{v}"))
        }
        DataType::Time64(unit) => {
            let v = match unit {
                TimeUnit::Microsecond => nanos(
                    a.as_primitive::<Time64MicrosecondType>().value(i) as i128,
                    1_000,
                ),
                _ => a.as_primitive::<Time64NanosecondType>().value(i) as i128,
            };
            json!(format!("T:{v}"))
        }
        DataType::Duration(unit) => {
            let v = match unit {
                TimeUnit::Second => nanos(
                    a.as_primitive::<DurationSecondType>().value(i) as i128,
                    1_000_000_000,
                ),
                TimeUnit::Millisecond => nanos(
                    a.as_primitive::<DurationMillisecondType>().value(i) as i128,
                    1_000_000,
                ),
                TimeUnit::Microsecond => nanos(
                    a.as_primitive::<DurationMicrosecondType>().value(i) as i128,
                    1_000,
                ),
                TimeUnit::Nanosecond => a.as_primitive::<DurationNanosecondType>().value(i) as i128,
            };
            json!(format!("D:{v}"))
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            json!(format!(
                "i:{},0,0",
                a.as_primitive::<IntervalYearMonthType>().value(i)
            ))
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let v = a.as_primitive::<IntervalDayTimeType>().value(i);
            json!(format!(
                "i:0,{},{}",
                v.days,
                v.milliseconds as i128 * 1_000_000
            ))
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let v = a.as_primitive::<IntervalMonthDayNanoType>().value(i);
            json!(format!("i:{},{},{}", v.months, v.days, v.nanoseconds))
        }
        DataType::List(_) => list(&a.as_list::<i32>().value(i)),
        DataType::LargeList(_) => list(&a.as_list::<i64>().value(i)),
        DataType::ListView(_) => list(&a.as_list_view::<i32>().value(i)),
        DataType::FixedSizeList(_, _) => list(&a.as_fixed_size_list().value(i)),
        DataType::Struct(_) => Value::Array(
            a.as_struct()
                .columns()
                .iter()
                .map(|c| cell(&plain(c), i))
                .collect(),
        ),
        DataType::Map(_, _) => {
            let m = a.as_map().value(i);
            let (k, v) = (plain(m.column(0)), plain(m.column(1)));
            Value::Array(
                (0..m.len())
                    .map(|j| Value::Array(vec![cell(&k, j), cell(&v, j)]))
                    .collect(),
            )
        }
        other => panic!("no normal form for {other}"),
    }
}

fn list(a: &ArrayRef) -> Value {
    let a = plain(a);
    Value::Array((0..a.len()).map(|j| cell(&a, j)).collect())
}

fn text(s: &str) -> Value {
    Value::String(format!("s:{s}"))
}

fn bytes(b: &[u8]) -> Value {
    let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
    Value::String(format!("b:{hex}"))
}

fn float(f: f64) -> Value {
    let s = if f.is_nan() {
        "NaN".to_string()
    } else if f == 0.0 {
        "0".to_string()
    } else {
        format!("{f:?}")
    };
    Value::String(format!("f:{s}"))
}

/// An unscaled integer's digits at `scale`, as a decimal with no trailing zeros.
fn exact(unscaled: &str, scale: i8) -> String {
    let (neg, digits) = match unscaled.strip_prefix('-') {
        Some(d) => (true, d),
        None => (false, unscaled),
    };
    let s = if scale <= 0 {
        let mut d = digits.to_string();
        if d != "0" {
            d.extend(std::iter::repeat_n('0', (-scale) as usize));
        }
        d
    } else {
        let scale = scale as usize;
        let padded = format!("{digits:0>width$}", width = scale + 1);
        let (int, frac) = padded.split_at(padded.len() - scale);
        let frac = frac.trim_end_matches('0');
        if frac.is_empty() {
            int.to_string()
        } else {
            format!("{int}.{frac}")
        }
    };
    if neg && s != "0" {
        return format!("-{s}");
    }
    s
}

fn number(v: &str) -> Option<(bool, f64)> {
    if let Some(f) = v.strip_prefix("f:") {
        return Some((true, f.parse().ok()?));
    }
    v.strip_prefix("n:")
        .map(|n| (false, n.parse().unwrap_or(f64::NAN)))
}

/// Equal, or the same number where either side is a float, to a relative 1e-12.
pub fn close(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::String(x), Value::String(y)) if x == y => true,
        (Value::String(x), Value::String(y)) => match (number(x), number(y)) {
            (Some((fx, x)), Some((fy, y))) if fx || fy => {
                (x.is_nan() && y.is_nan())
                    || x == y
                    || (x - y).abs() <= 1e-12 * x.abs().max(y.abs())
            }
            _ => false,
        },
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(a, b)| close(a, b))
        }
        (a, b) => a == b,
    }
}

/// `got` against `want`: in order if `ordered`, otherwise as multisets.
pub fn same(want: &[Value], got: &[Value], ordered: bool) -> bool {
    if want.len() != got.len() {
        return false;
    }
    if ordered {
        return want.iter().zip(got).all(|(a, b)| close(a, b));
    }
    let key = |v: &&Value| v.to_string();
    let mut w: Vec<&Value> = want.iter().collect();
    let mut g: Vec<&Value> = got.iter().collect();
    w.sort_by_key(key);
    g.sort_by_key(key);
    if w.iter().zip(&g).all(|(a, b)| close(a, b)) {
        return true;
    }
    // Floats that differ in the last places can sort apart; match them up one by one.
    g.iter().all(|r| match w.iter().position(|x| close(x, r)) {
        Some(i) => {
            w.swap_remove(i);
            true
        }
        None => false,
    })
}

/// One frozen statement. `rows` absent means the statement is refused; `may_refuse` means a
/// refusal is also accepted, where Burrmill is stricter than the reference was.
pub struct Case {
    pub line: Value,
}

impl Case {
    pub fn sql(&self) -> &str {
        self.line["sql"].as_str().expect("sql")
    }

    pub fn tag(&self) -> Option<&str> {
        self.line["tag"].as_str()
    }

    /// Why `got` is not the frozen answer, if it is not.
    pub fn check(&self, got: &Result<Vec<RecordBatch>, String>) -> Result<(), String> {
        let ordered = self.line["ordered"].as_bool().unwrap_or(false);
        let may_refuse = self.line["may_refuse"].as_bool().unwrap_or(false);
        match (self.line.get("rows"), got) {
            (None, Err(_)) => Ok(()),
            (None, Ok(b)) => Err(format!("answered where refused: {}", clip(&rows(b)))),
            (Some(_), Err(_)) if may_refuse => Ok(()),
            (Some(_), Err(e)) => Err(format!("refused: {e}")),
            (Some(Value::Array(want)), Ok(b)) => {
                let got = rows(b);
                if same(want, &got, ordered) {
                    Ok(())
                } else {
                    Err(format!("want {}\n    got  {}", clip(want), clip(&got)))
                }
            }
            (Some(_), Ok(_)) => Err("malformed fixture".into()),
        }
    }
}

fn clip(v: &[Value]) -> String {
    serde_json::to_string(v)
        .unwrap()
        .chars()
        .take(400)
        .collect()
}

/// A fixture line: the statement, and its answer or `None` for a refusal.
pub fn line(sql: &str, ordered: bool, tag: Option<&str>, rows: Option<Vec<Value>>) -> Value {
    let mut o = serde_json::Map::new();
    o.insert("sql".into(), json!(sql));
    if ordered {
        o.insert("ordered".into(), json!(true));
    }
    if let Some(t) = tag {
        o.insert("tag".into(), json!(t));
    }
    if let Some(r) = rows {
        o.insert("rows".into(), Value::Array(r));
    }
    Value::Object(o)
}

pub fn read(path: &std::path::Path) -> Vec<Case> {
    std::fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("{}: {e}", path.display()))
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with("//"))
        .map(|l| Case {
            line: serde_json::from_str(l).expect("fixture line"),
        })
        .collect()
}

/// Every case in `path` against `answer`, failing with the ones that differ. `BURRMILL_BLESS=1`
/// rewrites the file from `answer` instead: for a deliberate change, whose diff is then reviewed.
pub fn check_file(
    path: &std::path::Path,
    answer: impl Fn(&str) -> Result<Vec<RecordBatch>, String>,
) {
    let bless = std::env::var("BURRMILL_BLESS").is_ok_and(|v| v == "1");
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let mut out = String::new();
    let (mut checked, mut failed) = (0, Vec::new());
    for l in text.lines() {
        if l.is_empty() || l.starts_with("//") {
            out.push_str(l);
            out.push('\n');
            continue;
        }
        let mut case = Case {
            line: serde_json::from_str(l).expect("fixture line"),
        };
        let got = answer(case.sql());
        checked += 1;
        if let Err(why) = case.check(&got) {
            if bless {
                let o = case.line.as_object_mut().unwrap();
                o.remove("may_refuse");
                match &got {
                    Ok(b) => o.insert("rows".into(), Value::Array(rows(b))),
                    Err(_) => o.remove("rows"),
                };
            } else {
                failed.push(format!("{}\n    {why}", case.sql()));
            }
        }
        out.push_str(&serde_json::to_string(&case.line).unwrap());
        out.push('\n');
    }
    if bless {
        std::fs::write(path, out).unwrap();
    }
    assert!(checked > 0, "no cases in {}", path.display());
    assert!(
        failed.is_empty(),
        "{} of {checked} frozen answers differ (BURRMILL_BLESS=1 to accept a deliberate change):\n{}",
        failed.len(),
        failed.join("\n")
    );
}
