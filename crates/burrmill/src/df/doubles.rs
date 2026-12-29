//! `DuckDoubles`: DECIMAL to DOUBLE as DuckDB 2.0 casts it, to the nearest double.
//!
//! Arrow's cast makes the unscaled integer a double and then divides by 10^scale, which rounds
//! twice once the integer is past 2^53: the literal `0.049999999999999996` became `0.05`, and so
//! `0.1` as a `DECIMAL(3,1)`. DuckDB 1.5 added the integer part to the fraction over 10^scale,
//! which rounds twice too; the 2.0.1 CLI rounds once.
//!
//! The rule runs last, after the passes that add casts of their own.

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Float64Array};
use arrow::datatypes::{DataType, Decimal128Type};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Result, ScalarValue, plan_err};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{
    Cast, ColumnarValue, Expr, ExprSchemable, LogicalPlan, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TryCast, Volatility,
};
use datafusion_optimizer::analyzer::AnalyzerRule;

/// The double nearest to `v / 10^scale`.
pub fn decimal_to_double(v: i128, scale: i8) -> f64 {
    if scale == 0 {
        return v as f64;
    }
    // Both sides exact in a double, so the one division is the only rounding.
    if v.unsigned_abs() <= 1u128 << 53 && (1..=22).contains(&scale) {
        return v as f64 / 10f64.powi(i32::from(scale));
    }
    // 10^21 is under 2^70, so the shifted numerator below fits in 128 bits.
    if v != 0 && (1..=21).contains(&scale) {
        let q = nearest_quotient(v.unsigned_abs(), 10u128.pow(scale as u32));
        return if v < 0 { -q } else { q };
    }
    through_text(v, scale)
}

/// The double nearest to `v / 10^scale`, read from decimal text, which Rust rounds correctly.
fn through_text(v: i128, scale: i8) -> f64 {
    format!("{v}e{}", -i32::from(scale))
        .parse()
        .expect("digits and an exponent are a number")
}

/// The double nearest to `n / d`, for `n` over zero and `d` under 2^70: `n / d` is scaled by a
/// power of two to a quotient of 55 or 56 bits, whose lowest bit records a remainder, so the one
/// conversion to a double rounds as the exact quotient would.
fn nearest_quotient(n: u128, d: u128) -> f64 {
    let bits = |x: u128| 128 - x.leading_zeros() as i32;
    let shift = 55 + bits(d) - bits(n);
    let (n, d) = if shift >= 0 {
        (n << shift, d)
    } else {
        (n, d << -shift)
    };
    let q = (n / d) | u128::from(!n.is_multiple_of(d));
    q as f64 * 2f64.powi(-shift)
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalToDouble {
    sig: Signature,
}

impl DecimalToDouble {
    pub fn udf() -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self {
            sig: Signature::user_defined(Volatility::Immutable),
        }))
    }
}

impl ScalarUDFImpl for DecimalToDouble {
    fn name(&self) -> &str {
        "burrmill_decimal_to_double"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [t @ DataType::Decimal128(..)] => Ok(vec![t.clone()]),
            _ => plan_err!("burrmill_decimal_to_double takes a DECIMAL"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }
    // NULL exactly where the DECIMAL is, as the cast it replaces: a union's schema derived before
    // this rule ran would otherwise disagree with the physical plan.
    fn return_field_from_args(
        &self,
        args: datafusion_expr::ReturnFieldArgs,
    ) -> Result<arrow::datatypes::FieldRef> {
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        Ok(Arc::new(arrow::datatypes::Field::new(
            self.name(),
            DataType::Float64,
            nullable,
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [a] = args.args.as_slice() else {
            return plan_err!("burrmill_decimal_to_double takes one argument");
        };
        let DataType::Decimal128(_, s) = a.data_type() else {
            return plan_err!("burrmill_decimal_to_double takes a DECIMAL");
        };
        let convert = |d: &arrow::array::Decimal128Array| -> Float64Array {
            d.iter()
                .map(|v| v.map(|v| decimal_to_double(v, s)))
                .collect()
        };
        Ok(match a {
            ColumnarValue::Array(x) => ColumnarValue::Array(Arc::new(convert(
                x.as_primitive::<Decimal128Type>(),
            )) as ArrayRef),
            ColumnarValue::Scalar(x) => {
                let d = x.to_array()?;
                ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &convert(d.as_primitive::<Decimal128Type>()),
                    0,
                )?)
            }
        })
    }
}

#[derive(Debug)]
pub struct DuckDoubles {
    f: Arc<ScalarUDF>,
}

impl Default for DuckDoubles {
    fn default() -> Self {
        Self {
            f: DecimalToDouble::udf(),
        }
    }
}

impl AnalyzerRule for DuckDoubles {
    fn name(&self) -> &str {
        "duck_doubles"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|p| {
            // Only a cast to DOUBLE is rewritten, so a node with none is passed over untouched.
            if !super::dag::holds(&p, |e| {
                matches!(e, Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })
                    if field.data_type() == &DataType::Float64)
            }) {
                return Ok(Transformed::no(p));
            }
            let schema = super::dag::input_schema(&p);
            let names_matter = matches!(
                p,
                LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_)
            );
            p.map_expressions(|e| {
                super::dag::keeping_name(e, names_matter, |e| {
                    e.transform_up(|e| {
                        let inner = match &e {
                            Expr::Cast(Cast { expr, field })
                            | Expr::TryCast(TryCast { expr, field })
                                if field.data_type() == &DataType::Float64 =>
                            {
                                expr
                            }
                            _ => return Ok(Transformed::no(e)),
                        };
                        if !matches!(inner.get_type(&schema)?, DataType::Decimal128(..)) {
                            return Ok(Transformed::no(e));
                        }
                        Ok(Transformed::yes(Expr::ScalarFunction(
                            ScalarFunction::new_udf(
                                Arc::clone(&self.f),
                                vec![inner.as_ref().clone()],
                            ),
                        )))
                    })
                })
            })
        })
        .map(|t| t.data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The integer path gives what reading the decimal text gives, over every scale it takes and
    /// values of every width, ties and their neighbours among them.
    #[test]
    fn the_integer_path_rounds_as_reading_the_text_does() {
        let mut x = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for i in 0..200_000_u32 {
            let scale = (next() % 21 + 1) as i8;
            let wide = (u128::from(next()) << 64 | u128::from(next())) >> (next() % 127 + 1);
            let v = wide as i128 * if i % 2 == 0 { 1 } else { -1 };
            // A multiple of the unit, so the quotient lands on or beside a tie between doubles.
            let unit = 10i128.pow(scale as u32);
            let tie = ((1i128 << 53) + i128::from(next() % 64) * 2 + 1).checked_mul(unit);
            for v in [Some(v), tie, tie.map(|t| t - 1), tie.map(|t| t + 1)] {
                let Some(v) = v else { continue };
                assert_eq!(
                    decimal_to_double(v, scale),
                    through_text(v, scale),
                    "{v}e-{scale}"
                );
            }
        }
        for v in [i128::MAX, i128::MIN, 1, -1] {
            for scale in 1..=21 {
                assert_eq!(decimal_to_double(v, scale), through_text(v, scale));
            }
        }
    }

    #[test]
    fn rounds_as_duckdb_does() {
        // Each answer is DuckDB 2.0.1's: the nearest double, rounded once.
        assert_eq!(
            decimal_to_double(47582028310819253533, 0),
            4.758202831081925e19
        );
        assert_eq!(
            decimal_to_double(-18014398509481987, 0),
            -1.8014398509481988e16
        );
        assert_eq!(decimal_to_double(-1, 0), -1.0);
        assert_eq!(decimal_to_double(1743532650, 9), 1.74353265);
        // Past 2^53: integer part plus fraction gave 9791626625542364.0.
        assert_eq!(
            decimal_to_double(9791626625542365709860864, 9),
            9791626625542366.0
        );
        // The unscaled integer as a double is 5e16, which over 10^18 is 0.05.
        assert_eq!(
            decimal_to_double(49999999999999996, 18),
            0.049999999999999996
        );
        assert_eq!(decimal_to_double(125, -2), 12500.0);
    }
}
