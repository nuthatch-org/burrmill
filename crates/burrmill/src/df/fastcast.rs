//! `FastTextCasts`: `[TRY_]CAST(text AS DECIMAL(p,0))` without Arrow's general-purpose string parser.
//!
//! nuthatch's views cast text to HUGEINT at 305 sites, and on graph-allocations the cast was most
//! of a scan's time. Text that is an optional `-` and at most `p` significant digits is parsed
//! straight to i128. Anything else is read as DuckDB reads it ([`super::wide::duck_number`]), which
//! Arrow's cast does not: `1e3`, `1_000`. This runs last, after the checked arithmetic rule, which
//! finds lossy values by the `TRY_CAST` this replaces.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Decimal128Builder};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::DataType;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result, ScalarValue, exec_datafusion_err, plan_err};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{
    Cast, ColumnarValue, Expr, ExprSchemable, LogicalPlan, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion_optimizer::analyzer::AnalyzerRule;

#[derive(Debug, Default)]
pub struct FastTextCasts;

impl AnalyzerRule for FastTextCasts {
    fn name(&self) -> &str {
        "fast_text_casts"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        super::dag::transform_up(plan, |p, _| {
            if !super::dag::holds(&p, is_cast) {
                return Ok(Transformed::no(p));
            }
            let schema = super::dag::input_schema(&p);
            let names_matter = matches!(
                p,
                LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_)
            );
            let t = p.map_expressions(|e| {
                if !e.exists(|x| Ok(is_cast(x)))? {
                    return Ok(Transformed::no(e));
                }
                let was = e.clone();
                let t = e.transform_up(|e| fast(e, &schema))?;
                if t.transformed && names_matter {
                    Ok(Transformed::yes(super::dag::alias_back(&was, t.data)))
                } else {
                    Ok(t)
                }
            })?;
            if t.transformed {
                Ok(Transformed::yes(t.data.recompute_schema()?))
            } else {
                Ok(t)
            }
        })
        .map(|t| t.data)
    }
}

fn is_cast(e: &Expr) -> bool {
    matches!(e, Expr::Cast(_) | Expr::TryCast(_))
}

fn is_text(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8)
}

fn fast(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    // A DOUBLE past FLOAT's range refuses where Arrow answers infinity (#424).
    if let Expr::Cast(Cast { expr, field })
    | Expr::TryCast(datafusion_expr::TryCast { expr, field }) = &e
        && field.data_type() == &DataType::Float32
        && expr.get_type(schema)? == DataType::Float64
    {
        let udf = Arc::new(ScalarUDF::from(super::doubletext::DoubleToFloat::new(
            matches!(e, Expr::TryCast(_)),
        )));
        return Ok(Transformed::yes(Expr::ScalarFunction(
            ScalarFunction::new_udf(udf, vec![expr.as_ref().clone()]),
        )));
    }
    // A float cast to an integer type rounds ties to even, as DuckDB does; Arrow rounds them away
    // from zero.
    if let Expr::Cast(Cast { expr, field })
    | Expr::TryCast(datafusion_expr::TryCast { expr, field }) = &e
        && field.data_type().is_integer()
        && matches!(
            expr.get_type(schema)?,
            DataType::Float64 | DataType::Float32
        )
        && !matches!(expr.as_ref(), Expr::ScalarFunction(f) if f.func.name() == "burrmill_rint")
    {
        let udf = Arc::new(ScalarUDF::from(super::doubletext::RoundTiesEven::new()));
        let rounded =
            Expr::ScalarFunction(ScalarFunction::new_udf(udf, vec![expr.as_ref().clone()]));
        let swapped = match &e {
            Expr::TryCast(_) => Expr::TryCast(datafusion_expr::TryCast::new_from_field(
                Box::new(rounded),
                Arc::clone(field),
            )),
            _ => Expr::Cast(Cast::new_from_field(Box::new(rounded), Arc::clone(field))),
        };
        return Ok(Transformed::yes(swapped));
    }
    // Text to a list of text is read as DuckDB reads it (#424), not as one element.
    let list_cast = match &e {
        Expr::Cast(Cast { expr, field }) => Some((expr, field, false)),
        Expr::TryCast(datafusion_expr::TryCast { expr, field }) => Some((expr, field, true)),
        _ => None,
    };
    if let Some((inner, field, safe)) = list_cast
        && let Some(shape) = super::textlist::list_shape(field.data_type())
        && is_text(&inner.get_type(schema)?)
    {
        let udf = Arc::new(ScalarUDF::from(super::textlist::TextToList::new(
            field.data_type().clone(),
            shape,
            safe,
        )));
        return Ok(Transformed::yes(Expr::ScalarFunction(
            ScalarFunction::new_udf(udf, vec![inner.as_ref().clone()]),
        )));
    }
    // `TRY_CAST` to an integer reads hex as `CAST` does, with NULL for what it cannot; this runs
    // after the checked rule that looks for `TRY_CAST`, so replacing it here hides nothing.
    if let Expr::TryCast(datafusion_expr::TryCast { expr, field }) = &e
        && field.data_type().is_integer()
        && is_text(&expr.get_type(schema)?)
    {
        let udf = Arc::new(ScalarUDF::from(TextToInt {
            sig: Signature::any(1, Volatility::Immutable),
            to: field.data_type().clone(),
            safe: true,
        }));
        return Ok(Transformed::yes(Expr::ScalarFunction(
            ScalarFunction::new_udf(udf, vec![expr.as_ref().clone()]),
        )));
    }
    if let Expr::TryCast(datafusion_expr::TryCast { expr, field }) = &e
        && let Expr::ScalarFunction(f) = expr.as_ref()
        && f.func.name() == HUGEINT_SOURCE
        && is_text(&f.args[0].get_type(schema)?)
        && let DataType::Decimal128(p, 0) = field.data_type()
    {
        let udf = Arc::new(ScalarUDF::from(TextToDecimal {
            sig: Signature::any(1, Volatility::Immutable),
            precision: *p,
            safe: true,
            hugeint: true,
        }));
        return Ok(Transformed::yes(Expr::ScalarFunction(
            ScalarFunction::new_udf(udf, f.args.clone()),
        )));
    }
    if let Expr::TryCast(datafusion_expr::TryCast { expr, field }) = &e
        && let DataType::Decimal128(p, 0) = field.data_type()
        && is_text(&expr.get_type(schema)?)
    {
        let udf = Arc::new(ScalarUDF::from(TextToDecimal {
            sig: Signature::any(1, Volatility::Immutable),
            precision: *p,
            safe: true,
            hugeint: false,
        }));
        return Ok(Transformed::yes(Expr::ScalarFunction(
            ScalarFunction::new_udf(udf, vec![expr.as_ref().clone()]),
        )));
    }
    let Expr::Cast(Cast { expr, field }) = &e else {
        return Ok(Transformed::no(e));
    };
    // A float written as text is laid out as DuckDB lays it out (#424).
    if is_text(field.data_type())
        && matches!(
            expr.get_type(schema)?,
            DataType::Float64 | DataType::Float32
        )
    {
        let udf = Arc::new(ScalarUDF::from(super::doubletext::DoubleToText::new(
            field.data_type().clone(),
        )));
        return Ok(Transformed::yes(Expr::ScalarFunction(
            ScalarFunction::new_udf(udf, vec![expr.as_ref().clone()]),
        )));
    }
    // A DECIMAL whose scale is its width has no integer digit, and DuckDB writes none: `.100`.
    if is_text(field.data_type())
        && let DataType::Decimal128(p, s) = expr.get_type(schema)?
        && s > 0
        && i16::from(p) == i16::from(s)
    {
        let udf = Arc::new(ScalarUDF::from(FractionOnlyToText {
            sig: Signature::any(1, Volatility::Immutable),
            to: field.data_type().clone(),
        }));
        return Ok(Transformed::yes(Expr::ScalarFunction(
            ScalarFunction::new_udf(udf, vec![expr.as_ref().clone()]),
        )));
    }
    if !is_text(&expr.get_type(schema)?) {
        return Ok(Transformed::no(e));
    }
    if field.data_type().is_integer() {
        let udf = Arc::new(ScalarUDF::from(TextToInt {
            sig: Signature::any(1, Volatility::Immutable),
            to: field.data_type().clone(),
            safe: false,
        }));
        return Ok(Transformed::yes(Expr::ScalarFunction(
            ScalarFunction::new_udf(udf, vec![expr.as_ref().clone()]),
        )));
    }
    let DataType::Decimal128(p, 0) = field.data_type() else {
        return Ok(Transformed::no(e));
    };
    let udf = Arc::new(ScalarUDF::from(TextToDecimal {
        sig: Signature::any(1, Volatility::Immutable),
        precision: *p,
        safe: false,
        hugeint: false,
    }));
    Ok(Transformed::yes(Expr::ScalarFunction(
        ScalarFunction::new_udf(udf, vec![expr.as_ref().clone()]),
    )))
}

/// `burrmill_fraction_text(x)`: `CAST(x AS VARCHAR)` for a DECIMAL(s,s), written without the `0`
/// before the point, as DuckDB writes it (`.100`, `-.100`).
#[derive(Debug, PartialEq, Eq, Hash)]
struct FractionOnlyToText {
    sig: Signature,
    to: DataType,
}

impl ScalarUDFImpl for FractionOnlyToText {
    fn name(&self) -> &str {
        "burrmill_fraction_text"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.to.clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let text = cast_with_options(&a, &DataType::Utf8, &CastOptions::default())?;
        let mut out = arrow::array::StringBuilder::new();
        for v in text.as_string::<i32>() {
            match v {
                Some(v) => match v.strip_prefix("-0.") {
                    Some(rest) => out.append_value(format!("-.{rest}")),
                    None => match v.strip_prefix("0.") {
                        Some(rest) => out.append_value(format!(".{rest}")),
                        None => out.append_value(v),
                    },
                },
                None => out.append_null(),
            }
        }
        let arr: ArrayRef = cast_with_options(
            &(Arc::new(out.finish()) as ArrayRef),
            &self.to,
            &CastOptions::default(),
        )?;
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&arr, 0)?))
        } else {
            Ok(ColumnarValue::Array(arr))
        }
    }
}

/// `burrmill_text_to_decimal(x)`: `CAST(x AS DECIMAL(p,0))`, with the common case parsed directly.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TextToDecimal {
    sig: Signature,
    precision: u8,
    /// `TRY_CAST`: NULL where `CAST` would refuse.
    safe: bool,
    /// Written as HUGEINT: what DuckDB's HUGEINT holds past 38 digits refuses rather than reading NULL.
    hugeint: bool,
}

/// Text as DuckDB's DECIMAL(p,0) cast reads it, if the value has at most `p` digits.
fn duck_decimal(s: &str, precision: u8) -> Option<i128> {
    duck_int(s).filter(|v| {
        10u128
            .checked_pow(u32::from(precision))
            .is_none_or(|m| v.unsigned_abs() < m)
    })
}

/// Eight ASCII digits as the number they write; `None` if any byte is not a digit. The bytes are
/// tested, and neighbours joined into pairs, fours and the eight, inside one `u64`.
#[inline(always)]
fn eight_digits(b: &[u8; 8]) -> Option<u64> {
    const ZEROS: u64 = 0x3030_3030_3030_3030;
    const HIGH: u64 = 0xf0f0_f0f0_f0f0_f0f0;
    const PAIRS: u64 = 0x0000_00ff_0000_00ff;
    let x = u64::from_le_bytes(*b);
    // `0` to `9` are 0x30 to 0x39: the high half is 3, and still 3 with 6 added.
    if x & HIGH != ZEROS || x.wrapping_add(0x0606_0606_0606_0606) & HIGH != ZEROS {
        return None;
    }
    let x = x - ZEROS;
    let x = x * 10 + (x >> 8);
    let high = (x & PAIRS).wrapping_mul(100 + (1_000_000 << 32));
    let low = ((x >> 16) & PAIRS).wrapping_mul(1 + (10_000 << 32));
    Some(high.wrapping_add(low) >> 32)
}

/// An optional `-` and 1..=p significant digits, p at most 38, as i128; `None` for any other text,
/// which its caller then reads the slow way. Every text to integer path tries this first.
pub(super) fn plain(s: &str, precision: u8) -> Option<i128> {
    let b = s.as_bytes();
    let (neg, mut digits) = match b.first()? {
        b'-' => (true, &b[1..]),
        _ => (false, b),
    };
    if digits.is_empty() {
        return None;
    }
    if digits.len() > precision as usize {
        let zeros = digits.iter().take_while(|&&d| d == b'0').count();
        digits = &digits[zeros..];
        if digits.len() > precision as usize {
            return None;
        }
    }
    // The digits left over from the eights come first, so each step after them is one multiply.
    let (head, eights) = digits.as_rchunks::<8>();
    let mut first = 0u64;
    for &d in head {
        let d = d.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        first = first * 10 + u64::from(d);
    }
    let mut v = i128::from(first);
    for e in eights {
        v = v * 100_000_000 + i128::from(eight_digits(e)?);
    }
    Some(if neg { -v } else { v })
}

impl ScalarUDFImpl for TextToDecimal {
    fn name(&self) -> &str {
        "burrmill_text_to_decimal"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if !is_text(&args[0]) {
            return plan_err!("burrmill_text_to_decimal takes text, not {}", args[0]);
        }
        Ok(DataType::Decimal128(self.precision, 0))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let mut out = Decimal128Builder::with_capacity(a.len());
        let mut each = |_: usize, s: Option<&str>| -> Result<()> {
            let Some(s) = s else {
                out.append_null();
                return Ok(());
            };
            match plain(s, self.precision).or_else(|| duck_decimal(s, self.precision)) {
                Some(v) => out.append_value(v),
                None if self.hugeint && duck_hugeint(s).is_some() => return Err(past_decimal(s)),
                None if self.safe => out.append_null(),
                None => {
                    return Err(exec_datafusion_err!(
                        "Could not convert string '{s}' to DECIMAL({},0)",
                        self.precision
                    ));
                }
            }
            Ok(())
        };
        match a.data_type() {
            DataType::Utf8View => {
                let s = a.as_string_view();
                for i in 0..s.len() {
                    each(i, s.is_valid(i).then(|| s.value(i)))?
                }
            }
            DataType::Utf8 => {
                let s = a.as_string::<i32>();
                for i in 0..s.len() {
                    each(i, s.is_valid(i).then(|| s.value(i)))?
                }
            }
            _ => {
                let s = a.as_string::<i64>();
                for i in 0..s.len() {
                    each(i, s.is_valid(i).then(|| s.value(i)))?
                }
            }
        }
        let arr: ArrayRef = Arc::new(out.finish().with_precision_and_scale(self.precision, 0)?);
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&arr, 0)?))
        } else {
            Ok(ColumnarValue::Array(arr))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::wide::Wide;
    use super::{duck_int, plain};

    /// [`plain`] a digit at a time, as it was first written.
    fn by_digit(s: &str, precision: u8) -> Option<i128> {
        let digits = s.strip_prefix('-').unwrap_or(s);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        if digits.trim_start_matches('0').len() > precision as usize {
            return None;
        }
        let v = digits
            .bytes()
            .fold(0i128, |v, d| v * 10 + i128::from(d - b'0'));
        Some(if s.starts_with('-') { -v } else { v })
    }

    #[test]
    fn eight_at_a_time_reads_what_a_digit_at_a_time_reads() {
        // What it reads, the slow readers its callers would have asked read as the same number.
        let same = |s: &str, p: u8| {
            let v = plain(s, p);
            assert_eq!(v, by_digit(s, p), "{s:?} at {p}");
            if v.is_some() {
                assert_eq!(duck_int(s), v, "{s:?}");
                let wide = Wide::<5>::parse_integer(s).unwrap();
                assert_eq!(wide, v.map(Wide::from_i128), "{s:?}");
            }
        };
        for len in 0..=41usize {
            for (sign, zeros) in [("", 0), ("-", 0), ("", 1), ("-", 3), ("", 9), ("", len)] {
                let digits = (0..len).map(|i| match i < zeros {
                    true => '0',
                    false => char::from(b'1' + (i * 7 % 9) as u8),
                });
                let s: String = sign.chars().chain(digits).collect();
                (1..=38).for_each(|p| same(&s, p));
                // Every ASCII byte, and a digit that is not ASCII, at every place.
                for at in 0..s.len() {
                    for c in (0..=127u8).map(char::from).chain(['\u{663}', '\u{ff11}']) {
                        same(&format!("{}{c}{}", &s[..at], &s[at + 1..]), 38);
                    }
                }
            }
        }
    }

    #[test]
    fn the_fast_path_takes_only_what_is_plainly_an_integer() {
        assert_eq!(plain("0", 38), Some(0));
        assert_eq!(plain("-17", 38), Some(-17));
        assert_eq!(plain("00042", 38), Some(42));
        assert_eq!(plain(&"9".repeat(38), 38), Some(10i128.pow(38) - 1));
        for s in ["", "-", "+1", " 1", "1 ", "1.0", "1e3", &"9".repeat(39)] {
            assert_eq!(plain(s, 38), None, "{s:?}");
        }
        assert_eq!(plain("123", 2), None);
    }
}

/// `burrmill_text_to_int(x)`: `CAST(x AS <integer>)` as DuckDB reads it. DuckDB takes `0x`/`0X` hex
/// and `0b`/`0B` binary for integers of 64 bits or fewer (not HUGEINT, not DECIMAL), with
/// underscores between digits and surrounding spaces, no sign, and refuses what does not fit, as
/// measured with `burrmill-bench duck-eval`. A column with no such prefix goes to Arrow's cast.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct TextToInt {
    sig: Signature,
    to: DataType,
    /// `TRY_CAST`: NULL where `CAST` would refuse.
    safe: bool,
}

fn duck_int_name(t: &DataType) -> &'static str {
    match t {
        DataType::Int8 => "INT8",
        DataType::Int16 => "INT16",
        DataType::Int32 => "INT32",
        DataType::Int64 => "INT64",
        DataType::UInt8 => "UINT8",
        DataType::UInt16 => "UINT16",
        DataType::UInt32 => "UINT32",
        _ => "UINT64",
    }
}

/// A `0x`/`0b` literal's value; `Some(None)` when prefixed but malformed, `None` when unprefixed.
pub(crate) fn prefixed(s: &str) -> Option<Option<u128>> {
    let t = s.trim_matches(|c: char| c.is_ascii_whitespace());
    let (radix, digits) = match t.get(..2) {
        Some("0x" | "0X") => (16, &t[2..]),
        Some("0b" | "0B") => (2, &t[2..]),
        _ => return None,
    };
    if digits.is_empty()
        || digits.starts_with('_')
        || digits.ends_with('_')
        || digits.contains("__")
    {
        return Some(None);
    }
    let mut v: u128 = 0;
    for c in digits.chars().filter(|&c| c != '_') {
        let Some(d) = c.to_digit(radix) else {
            return Some(None);
        };
        match v
            .checked_mul(radix as u128)
            .and_then(|v| v.checked_add(d as u128))
        {
            Some(n) => v = n,
            None => return Some(None),
        }
    }
    Some(Some(v))
}

/// Unprefixed text as DuckDB's integer cast reads it ([`super::wide::duck_number`]); `None` for
/// anything else, or a value past `i128`.
fn duck_int(s: &str) -> Option<i128> {
    let n = super::wide::duck_number(s)?;
    let mut v: i128 = 0;
    for &d in &n.digits {
        v = v.checked_mul(10)?.checked_add(d as i128)?;
    }
    if v != 0 {
        for _ in 0..n.zeros {
            v = v.checked_mul(10)?;
        }
    }
    if n.round_up {
        v = v.checked_add(1)?;
    }
    Some(if n.neg { -v } else { v })
}

impl ScalarUDFImpl for TextToInt {
    fn name(&self) -> &str {
        "burrmill_text_to_int"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(self.to.clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let out = self.convert(&a)?;
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?)
        } else {
            ColumnarValue::Array(out)
        })
    }
}

impl TextToInt {
    pub(super) fn new(to: DataType, safe: bool) -> Self {
        Self {
            sig: Signature::any(1, Volatility::Immutable),
            to,
            safe,
        }
    }

    /// `a` read as `self.to`, a refused value an error or, if `safe`, NULL.
    pub(super) fn convert(&self, a: &ArrayRef) -> Result<ArrayRef> {
        use arrow::array::{Int64Builder, UInt64Builder};
        let strict = CastOptions {
            safe: self.safe,
            ..Default::default()
        };
        let signed = matches!(
            self.to,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        );
        let min: i128 = match self.to {
            DataType::Int8 => i8::MIN as i128,
            DataType::Int16 => i16::MIN as i128,
            DataType::Int32 => i32::MIN as i128,
            DataType::Int64 => i64::MIN as i128,
            _ => 0,
        };
        let max: i128 = match self.to {
            DataType::Int8 => i8::MAX as i128,
            DataType::Int16 => i16::MAX as i128,
            DataType::Int32 => i32::MAX as i128,
            DataType::Int64 => i64::MAX as i128,
            DataType::UInt8 => u8::MAX as i128,
            DataType::UInt16 => u16::MAX as i128,
            DataType::UInt32 => u32::MAX as i128,
            _ => u64::MAX as i128,
        };
        let refuse = |s: &str| {
            datafusion_common::DataFusionError::Execution(format!(
                "Conversion Error: Could not convert string '{s}' to {}",
                duck_int_name(&self.to)
            ))
        };
        let read = |s: &str| -> Result<Option<i128>> {
            // Plain digits have no prefix, and `duck_int` reads them as the same number.
            let v = match plain(s, 38) {
                Some(v) => Some(v),
                None => match prefixed(s) {
                    Some(v) => v.and_then(|v| i128::try_from(v).ok()),
                    None => duck_int(s),
                },
            };
            match v {
                Some(v) if v >= min && v <= max => Ok(Some(v)),
                _ if self.safe => Ok(None),
                _ => Err(refuse(s)),
            }
        };
        let wide: ArrayRef = if signed {
            let mut out = Int64Builder::with_capacity(a.len());
            each_text(a, |s| {
                out.append_option(s.map(read).transpose()?.flatten().map(|v| v as i64));
                Ok(())
            })?;
            Arc::new(out.finish())
        } else {
            let mut out = UInt64Builder::with_capacity(a.len());
            each_text(a, |s| {
                out.append_option(s.map(read).transpose()?.flatten().map(|v| v as u64));
                Ok(())
            })?;
            Arc::new(out.finish())
        };
        Ok(cast_with_options(&wide, &self.to, &strict)?)
    }
}

#[cfg(test)]
mod hex_tests {
    use super::{TextToInt, duck_int, prefixed};
    use arrow::array::{Array, ArrayRef, LargeStringArray, StringArray, StringViewArray};
    use arrow::datatypes::DataType;
    use arrow::util::display::array_value_to_string;
    use std::sync::Arc;

    #[test]
    fn integers_stop_at_the_edges_of_their_type() {
        for (to, least, most, below, above) in [
            (DataType::Int8, "-128", "127", "-129", "128"),
            (DataType::Int16, "-32768", "32767", "-32769", "32768"),
            (
                DataType::Int32,
                "-2147483648",
                "2147483647",
                "-2147483649",
                "2147483648",
            ),
            (
                DataType::Int64,
                "-9223372036854775808",
                "9223372036854775807",
                "-9223372036854775809",
                "9223372036854775808",
            ),
            (DataType::UInt8, "0", "255", "-1", "256"),
            (DataType::UInt16, "0", "65535", "-1", "65536"),
            (DataType::UInt32, "0", "4294967295", "-1", "4294967296"),
            (
                DataType::UInt64,
                "0",
                "18446744073709551615",
                "-1",
                "18446744073709551616",
            ),
        ] {
            let zeros = format!("{}{most}", "0".repeat(40));
            let hex = format!("0x{:x}", most.parse::<u64>().unwrap());
            let long = "9".repeat(60);
            let texts = [
                Some(least),
                Some(most),
                Some(&zeros),
                Some(&hex),
                Some("-0"),
                Some(" 7 "),
                Some("1e2"),
                None,
                Some(below),
                Some(above),
                Some(&long),
                Some("0xffffffffffffffffffffffffffffffff"),
                Some("x"),
            ];
            let want = [
                least, most, most, most, "0", "7", "100", "", "", "", "", "", "",
            ];
            let arrays: [ArrayRef; 3] = [
                Arc::new(StringArray::from(texts.to_vec())),
                Arc::new(LargeStringArray::from(texts.to_vec())),
                Arc::new(StringViewArray::from(texts.to_vec())),
            ];
            for a in arrays {
                let got = TextToInt::new(to.clone(), true).convert(&a).unwrap();
                assert_eq!(got.data_type(), &to);
                for (i, want) in want.iter().enumerate() {
                    assert_eq!(got.is_null(i), want.is_empty(), "{:?} as {to}", texts[i]);
                    assert_eq!(&array_value_to_string(&got, i).unwrap(), want);
                }
                // `CAST` takes the ones that fit and refuses each of the others.
                let cast = TextToInt::new(to.clone(), false);
                assert_eq!(&cast.convert(&a.slice(0, 8)).unwrap(), &got.slice(0, 8));
                for i in 8..texts.len() {
                    let e = cast.convert(&a.slice(i, 1)).unwrap_err().to_string();
                    assert!(e.contains(texts[i].unwrap()), "{e}");
                }
            }
        }
    }

    // Each as DuckDB 1.5 read it (`TRY_CAST(... AS BIGINT)`, `duck-eval`).
    #[test]
    fn plain_text_reads_as_duckdb_reads_it() {
        for (s, v) in [
            ("1.", Some(1)),
            (".5", Some(1)),
            ("1_000", Some(1000)),
            ("2.4999", Some(2)),
            ("-0.5", Some(-1)),
            ("1e-1", Some(0)),
            ("5e-1", Some(1)),
            ("00012", Some(12)),
            ("1 2", None),
            ("inf", None),
            ("-", None),
            ("1.5e1", Some(15)),
            ("+-1", None),
            ("\t7\n", Some(7)),
            (" 12 ", Some(12)),
            ("1.5", Some(2)),
            ("-2.5", Some(-3)),
            ("1e2", Some(100)),
            ("+7", Some(7)),
            ("", None),
            ("abc", None),
            ("9223372036854775807.5", Some(9223372036854775808)),
        ] {
            assert_eq!(duck_int(s), v, "{s:?}");
        }
    }

    // Each as DuckDB 1.5 read it (`duck-eval`).
    #[test]
    fn prefixes_read_as_duckdb_reads_them() {
        assert_eq!(prefixed("0x1F"), Some(Some(31)));
        assert_eq!(prefixed("0X1f"), Some(Some(31)));
        assert_eq!(prefixed(" 0x1f"), Some(Some(31)));
        assert_eq!(prefixed("0b101"), Some(Some(5)));
        assert_eq!(prefixed("0b1_01"), Some(Some(5)));
        for s in ["0b0__1", "0xF__F", "0b_1", "0b1_"] {
            assert_eq!(prefixed(s), Some(None), "{s:?}");
        }
        assert_eq!(prefixed("0x1_f"), Some(Some(31)));
        assert_eq!(prefixed("0x"), Some(None));
        assert_eq!(prefixed("0xg1"), Some(None));
        assert_eq!(prefixed("-0x1f"), None);
        assert_eq!(prefixed("42"), None);
    }
}

/// A text literal as DuckDB's binder casts it to the number it is compared with; `None` where
/// DuckDB's cast would refuse.
pub(crate) fn literal_as(s: &str, to: &DataType) -> Option<ScalarValue> {
    let int = |v: i128| ScalarValue::Decimal128(Some(v), 38, 0).cast_to(to).ok();
    match to {
        t if t.is_integer() => match prefixed(s) {
            Some(v) => int(i128::try_from(v?).ok()?),
            None => int(duck_int(s)?),
        },
        DataType::Decimal128(p, 0) => {
            Some(ScalarValue::Decimal128(Some(duck_decimal(s, *p)?), *p, 0))
        }
        t => ScalarValue::Utf8(Some(s.to_string())).cast_to(t).ok(),
    }
}

/// Text as DuckDB's HUGEINT cast reads it: all of i128, where DECIMAL(38,0) stops at 38 digits.
pub(crate) fn duck_hugeint(s: &str) -> Option<i128> {
    plain(s, 38).or_else(|| {
        super::wide::Wide::<3>::parse_integer(s)
            .ok()
            .flatten()?
            .to_i128()
    })
}

fn past_decimal(shown: &str) -> datafusion_common::DataFusionError {
    exec_datafusion_err!(
        "TRY_CAST({shown} AS HUGEINT): DuckDB's HUGEINT holds it and HUGEINT here is DECIMAL(38,0), \
         which does not, so it is refused rather than read as NULL"
    )
}

/// A whole float as DuckDB's HUGEINT cast reads it: NULL from 2^127 in magnitude, -2^127 included.
pub(crate) fn float_hugeint(v: f64) -> Option<i128> {
    (v.abs() < 2f64.powi(127)).then_some(v as i128)
}

pub(crate) fn each_text(a: &ArrayRef, mut f: impl FnMut(Option<&str>) -> Result<()>) -> Result<()> {
    match a.data_type() {
        DataType::Utf8View => {
            let s = a.as_string_view();
            (0..s.len()).try_for_each(|i| f(s.is_valid(i).then(|| s.value(i))))
        }
        DataType::Utf8 => {
            let s = a.as_string::<i32>();
            (0..s.len()).try_for_each(|i| f(s.is_valid(i).then(|| s.value(i))))
        }
        DataType::LargeUtf8 => {
            let s = a.as_string::<i64>();
            (0..s.len()).try_for_each(|i| f(s.is_valid(i).then(|| s.value(i))))
        }
        t => plan_err!("expected text, got {t}"),
    }
}

pub(crate) const HUGEINT_SOURCE: &str = "burrmill_hugeint_source";

/// The text, or the rounded DOUBLE, under a `TRY_CAST(x AS HUGEINT)`, so the rules after
/// `DuckSemantics` can still tell it from `AS DECIMAL(38,0)`. Passes `x` through, refusing what
/// HUGEINT holds past 38 digits; with `fits`, whether `x` reads as a HUGEINT at all, which is that
/// cast's `IS NOT NULL`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct HugeintSource {
    sig: Signature,
    fits: bool,
}

impl HugeintSource {
    pub(crate) fn udf(fits: bool) -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self {
            sig: Signature::any(1, Volatility::Immutable),
            fits,
        }))
    }
}

impl ScalarUDFImpl for HugeintSource {
    fn name(&self) -> &str {
        if self.fits {
            "burrmill_fits_hugeint"
        } else {
            HUGEINT_SOURCE
        }
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if !is_text(&args[0]) && args[0] != DataType::Float64 {
            return plan_err!("{} takes text or a DOUBLE, not {}", self.name(), args[0]);
        }
        Ok(if self.fits {
            DataType::Boolean
        } else {
            args[0].clone()
        })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let out: ArrayRef = if let Some(d) = a.as_primitive_opt::<arrow::datatypes::Float64Type>() {
            if self.fits {
                let fits = d.iter().map(|v| Some(v.and_then(float_hugeint).is_some()));
                Arc::new(fits.collect::<arrow::array::BooleanArray>())
            } else {
                for v in d.iter().flatten() {
                    if float_hugeint(v).is_some_and(|i| i.unsigned_abs() >= 10u128.pow(38)) {
                        return Err(past_decimal(&format!("{v:e}")));
                    }
                }
                a
            }
        } else if self.fits {
            let mut b = arrow::array::BooleanBuilder::with_capacity(a.len());
            each_text(&a, |s| {
                b.append_value(s.is_some_and(|s| duck_hugeint(s).is_some()));
                Ok(())
            })?;
            Arc::new(b.finish())
        } else {
            each_text(&a, |s| match s {
                Some(s) if plain(s, 38).is_none() && duck_decimal(s, 38).is_none() => {
                    match duck_hugeint(s) {
                        Some(_) => Err(past_decimal(&format!("'{s}'"))),
                        None => Ok(()),
                    }
                }
                _ => Ok(()),
            })?;
            a
        };
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}
