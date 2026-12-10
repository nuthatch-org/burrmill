//! `CAST(double AS VARCHAR)` as DuckDB writes it (#424): the shortest text that reads back as the
//! value, laid out as `fmt`'s `{}` does. A decimal exponent below -4 or from 16 up is written
//! `d.ddde+XX` (a sign, at least two digits), anything else in plain positional notation with `.0`
//! on a whole number. Arrow writes `1e100` and `1e15`, DuckDB `1e+100` and `1000000000000000.0`.
//! A DOUBLE cast to FLOAT refuses a finite value past FLOAT's range, as DuckDB does, where Arrow answers
//! infinity.
//!
//! A NaN is `nan`, as DuckDB writes it. FLOAT keeps Arrow's layout, whose exponent threshold DuckDB
//! sets lower (`1.2e+11`) than this one, except for the NaN.

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Float32Array, StringBuilder};
use arrow::datatypes::{DataType, Float32Type, Float64Type};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result, ScalarValue, exec_datafusion_err, plan_err};
use datafusion_expr::{
    ColumnarValue, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, ScalarFunctionArgs,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion_optimizer::analyzer::AnalyzerRule;

/// The text of a finite `value` given as Rust's shortest scientific form (`-1.2345e-7`).
fn lay_out(scientific: &str) -> String {
    let (mantissa, exp) = scientific.split_once('e').unwrap_or((scientific, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let (neg, mantissa) = match mantissa.strip_prefix('-') {
        Some(m) => (true, m),
        None => (false, mantissa),
    };
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let mut out = String::with_capacity(digits.len() + 8);
    if neg {
        out.push('-');
    }
    if !(-4..16).contains(&exp) {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        out.push(if exp < 0 { '-' } else { '+' });
        out.push_str(&format!("{:02}", exp.abs()));
    } else if exp < 0 {
        out.push_str("0.");
        out.push_str(&"0".repeat((-exp - 1) as usize));
        out.push_str(&digits);
    } else {
        let int_len = exp as usize + 1;
        if digits.len() <= int_len {
            out.push_str(&digits);
            out.push_str(&"0".repeat(int_len - digits.len()));
            out.push_str(".0");
        } else {
            out.push_str(&digits[..int_len]);
            out.push('.');
            out.push_str(&digits[int_len..]);
        }
    }
    out
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct DoubleToText {
    sig: Signature,
    to: DataType,
}

impl DoubleToText {
    pub(super) fn new(to: DataType) -> Self {
        Self {
            sig: Signature::any(1, Volatility::Immutable),
            to,
        }
    }
}

impl ScalarUDFImpl for DoubleToText {
    fn name(&self) -> &str {
        "burrmill_double_to_text"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args[0] {
            DataType::Float64 | DataType::Float32 => Ok(self.to.clone()),
            ref t => plan_err!("burrmill_double_to_text takes a DOUBLE or FLOAT, not {t}"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let mut out = StringBuilder::new();
        if let DataType::Float32 = a.data_type() {
            // FLOAT keeps Arrow's layout, whose exponent threshold is DuckDB's; only a NaN differs.
            for v in arrow::compute::cast(&a, &DataType::Utf8)?.as_string::<i32>() {
                match v {
                    Some("NaN") => out.append_value("nan"),
                    Some(s) => out.append_value(s),
                    None => out.append_null(),
                }
            }
            let text: ArrayRef = Arc::new(out.finish());
            let text = arrow::compute::cast(&text, &self.to)?;
            return Ok(if scalar {
                ColumnarValue::Scalar(ScalarValue::try_from_array(&text, 0)?)
            } else {
                ColumnarValue::Array(text)
            });
        }
        let mut push = |v: Option<(bool, String)>| match v {
            Some((true, s)) => out.append_value(lay_out(&s)),
            Some((false, s)) => out.append_value(s),
            None => out.append_null(),
        };
        for v in a.as_primitive::<Float64Type>() {
            push(v.map(|x| {
                if x.is_finite() {
                    (true, format!("{x:e}"))
                } else if x.is_nan() {
                    (false, "nan".to_string())
                } else {
                    (false, x.to_string())
                }
            }))
        }
        let text: ArrayRef = Arc::new(out.finish());
        let text = arrow::compute::cast(&text, &self.to)?;
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &text, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(text))
        }
    }
}

/// `VALUES (1.5::DOUBLE), (0.5)` is a DOUBLE column, as DuckDB resolves a DOUBLE beside a DECIMAL.
/// DataFusion's union of the two is a wide DECIMAL (`DECIMAL(30,15)`), whose value it then rounds
/// and casts differently. Where a column of VALUES is decimal and some row is a float cast to it,
/// every row is cast to the float type instead.
#[derive(Debug, Default)]
pub struct ValuesFloats;

impl AnalyzerRule for ValuesFloats {
    fn name(&self) -> &str {
        "values_floats"
    }
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up(|p| {
            let LogicalPlan::Values(v) = &p else {
                return Ok(Transformed::no(p));
            };
            let empty = DFSchema::empty();
            let mut rows = v.values.clone();
            let mut changed = false;
            for j in 0..v.schema.fields().len() {
                if !matches!(
                    v.schema.field(j).data_type(),
                    DataType::Decimal128(..) | DataType::Decimal256(..)
                ) {
                    continue;
                }
                // The cast to the column's type is the union's; one the statement wrote stays.
                let column = v.schema.field(j).data_type().clone();
                let inner = |e: &Expr| match e {
                    Expr::Cast(c) if c.field.data_type() == &column => (*c.expr).clone(),
                    e => e.clone(),
                };
                let mut target = None;
                for row in &rows {
                    match inner(&row[j]).get_type(&empty)? {
                        DataType::Float64 => target = Some(DataType::Float64),
                        DataType::Float32 if target.is_none() => target = Some(DataType::Float32),
                        _ => {}
                    }
                }
                let Some(target) = target else {
                    continue;
                };
                for row in &mut rows {
                    row[j] = inner(&row[j]).cast_to(&target, &empty)?;
                }
                changed = true;
            }
            if !changed {
                return Ok(Transformed::no(p));
            }
            Ok(Transformed::yes(LogicalPlanBuilder::values(rows)?.build()?))
        })
        .map(|t| t.data)
    }
}

/// `burrmill_rint(x)`: a FLOAT or DOUBLE rounded to a whole number, ties to even, as DuckDB's cast to
/// an integer rounds (`2.5::BIGINT` is 2, `1.5::BIGINT` is 2); Arrow's cast rounds ties away from
/// zero. NaN and infinities pass through to the cast, which refuses them.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct RoundTiesEven {
    sig: Signature,
}

impl RoundTiesEven {
    pub(super) fn new() -> Self {
        Self {
            sig: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RoundTiesEven {
    fn name(&self) -> &str {
        "burrmill_rint"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args[0] {
            DataType::Float64 | DataType::Float32 => Ok(args[0].clone()),
            ref t => plan_err!("burrmill_rint takes a DOUBLE or FLOAT, not {t}"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let out: ArrayRef = match a.data_type() {
            DataType::Float32 => Arc::new(
                a.as_primitive::<Float32Type>()
                    .unary::<_, Float32Type>(f32::round_ties_even),
            ),
            _ => Arc::new(
                a.as_primitive::<Float64Type>()
                    .unary::<_, Float64Type>(f64::round_ties_even),
            ),
        };
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}

/// `burrmill_double_to_float(x)`: `CAST(x AS FLOAT)`, refusing a finite value that overflows.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct DoubleToFloat {
    sig: Signature,
    /// `TRY_CAST`: NULL where `CAST` would refuse.
    safe: bool,
}

impl DoubleToFloat {
    pub(super) fn new(safe: bool) -> Self {
        Self {
            sig: Signature::any(1, Volatility::Immutable),
            safe,
        }
    }
}

impl ScalarUDFImpl for DoubleToFloat {
    fn name(&self) -> &str {
        "burrmill_double_to_float"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args[0] {
            DataType::Float64 => Ok(DataType::Float32),
            ref t => plan_err!("burrmill_double_to_float takes a DOUBLE, not {t}"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let mut out: Vec<Option<f32>> = Vec::with_capacity(a.len());
        for v in a.as_primitive::<Float64Type>() {
            out.push(match v {
                Some(x) if x.is_finite() && !(x as f32).is_finite() => {
                    if self.safe {
                        None
                    } else {
                        return Err(exec_datafusion_err!(
                            "Conversion Error: Type DOUBLE with value {} can't be cast because the value is out of range for the destination type FLOAT",
                            lay_out(&format!("{x:e}"))
                        ));
                    }
                }
                v => v.map(|x| x as f32),
            });
        }
        let out: ArrayRef = Arc::new(Float32Array::from(out));
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::lay_out;

    #[test]
    fn ties_round_to_even() {
        assert_eq!(2.5f64.round_ties_even(), 2.0);
        assert_eq!((-1.5f64).round_ties_even(), -2.0);
    }

    #[test]
    fn written_as_duckdb_writes_it() {
        let w = |x: f64| lay_out(&format!("{x:e}"));
        assert_eq!(w(1.0), "1.0");
        assert_eq!(w(-2.5), "-2.5");
        assert_eq!(w(100.0), "100.0");
        assert_eq!(w(0.0), "0.0");
        assert_eq!(w(0.0001), "0.0001");
        assert_eq!(w(0.00001), "1e-05");
        assert_eq!(w(123456.789), "123456.789");
        assert_eq!(w(1e15), "1000000000000000.0");
        assert_eq!(w(1e16), "1e+16");
        assert_eq!(w(1e100), "1e+100");
        assert_eq!(w(2f64.powi(81)), "2.4178516392292583e+24");
        assert_eq!(w(-1.5e300), "-1.5e+300");
    }
}
