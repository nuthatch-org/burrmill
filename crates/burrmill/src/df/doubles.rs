//! `DuckDoubles`: DECIMAL to DOUBLE the way DuckDB rounds it, which is not always correctly.
//!
//! DuckDB casts a DECIMAL to DOUBLE directly while the unscaled integer is within 2^53, and
//! otherwise as the integer part plus the fraction over 10^scale. Above DECIMAL(18) the unscaled
//! value is a hugeint, which DuckDB 2.0 converts to the nearest double, once (DuckDB 1.5 rounded
//! `lower + upper * 2^64`, twice; test/sql/types/hugeint/test_hugeint_to_floating_rounding.test
//! holds the 2.0 answers). The integer-part-plus-fraction rule for a positive scale is as in 1.5,
//! checked against it on 1,458 DECIMAL(38,9)s.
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

/// DuckDB's `Hugeint::Cast<double>`: the nearest double, rounded once.
fn hugeint(v: i128) -> f64 {
    v as f64
}

/// DuckDB's `TryCastDecimalToFloatingPoint`, for a DECIMAL of `precision` and `scale`.
pub fn decimal_to_double(v: i128, precision: u8, scale: i8) -> f64 {
    let int = |x: i128| if precision > 18 { hugeint(x) } else { x as f64 };
    let unit = 10f64.powi(scale as i32);
    if scale <= 0 || v.unsigned_abs() <= 1u128 << 53 {
        return int(v) / unit;
    }
    // `scale` is positive here; past 38, which Arrow's Decimal128 does not hold, 10^scale is too.
    let Some(p) = 10i128.checked_pow(scale.unsigned_abs().into()) else {
        return int(v) / unit;
    };
    int(v / p) + int(v % p) / unit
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
        let DataType::Decimal128(p, s) = a.data_type() else {
            return plan_err!("burrmill_decimal_to_double takes a DECIMAL");
        };
        let convert = |d: &arrow::array::Decimal128Array| -> Float64Array {
            d.iter()
                .map(|v| v.map(|v| decimal_to_double(v, p, s)))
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

    #[test]
    fn rounds_as_duckdb_does() {
        // Rounded once, to the nearest double (DuckDB 1.5 rounded twice and gave ...926e19).
        assert_eq!(
            decimal_to_double(47582028310819253533, 38, 0),
            4.758202831081925e19
        );
        assert_eq!(
            decimal_to_double(-18014398509481987, 38, 0),
            -1.8014398509481988e16
        );
        assert_eq!(decimal_to_double(-1, 38, 0), -1.0);
        assert_eq!(decimal_to_double(1743532650, 38, 9), 1.74353265);
        // Past 2^53, integer part plus fraction: DuckDB's 9791626625542364.0, not ...366.0.
        assert_eq!(
            decimal_to_double(9791626625542365709860864, 38, 9),
            9791626625542364.0
        );
    }
}
