//! `OpaqueCasts`: a `CAST` or `TRY_CAST` that can change or drop a value is not peeled off a
//! comparison.
//!
//! DataFusion's `unwrap_cast_in_comparison`, in the optimizer and again in the Parquet reader,
//! rewrites `CAST(a AS t) > 4` to `a > 4`. That compares the value the cast would have rounded
//! (`CAST(d AS DECIMAL(10,2)) = 3.13` over 3.1259), and answers for a value the cast refuses or
//! turns to NULL (apache/datafusion#23095). Such a cast is read through `burrmill_kept_cast`, an
//! identity neither rewrite sees through; a cast that keeps every value is left to them.
//!
//! Every such cast is read so, not only a compared one: a projected cast is moved into a
//! predicate by filter pushdown, after this rule has run.

use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef, TimeUnit};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result, plan_err};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{
    Cast, ColumnarValue, Distinct, Expr, ExprSchemable, LogicalPlan, Operator, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TryCast, Volatility,
};
use datafusion_optimizer::analyzer::AnalyzerRule;

#[derive(Debug)]
pub struct OpaqueCasts(Arc<ScalarUDF>);

impl Default for OpaqueCasts {
    fn default() -> Self {
        Self(Arc::new(ScalarUDF::from(KeptCast(Signature::any(
            1,
            Volatility::Immutable,
        )))))
    }
}

/// The identity a kept cast is read through: the cast's own type, nullability and metadata, so the
/// plan above it is typed as before.
#[derive(Debug, PartialEq, Eq, Hash)]
struct KeptCast(Signature);

impl ScalarUDFImpl for KeptCast {
    fn name(&self) -> &str {
        "burrmill_kept_cast"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [t] => Ok(t.clone()),
            _ => plan_err!("burrmill_kept_cast takes one argument"),
        }
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::clone(&args.arg_fields[0]))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(args.args.into_iter().next().expect("one argument"))
    }
}

impl AnalyzerRule for OpaqueCasts {
    fn name(&self) -> &str {
        "opaque_casts"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        super::dag::transform_up(plan, |p, _| {
            if !super::dag::holds(&p, is_cast_of_a_value) {
                return Ok(Transformed::no(p));
            }
            let schema = super::dag::input_schema(&p);
            let names_matter = matches!(
                p,
                LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_)
            );
            // DataFusion matches the `ORDER BY` of a `DISTINCT ON` to a key that is a cast, not
            // to one that is a kept cast. A key is not compared, and no filter reaches it.
            let keys = matches!(p, LogicalPlan::Distinct(Distinct::On(_)));
            let t = p.map_expressions(|e| {
                super::dag::keeping_name(e, names_matter, |e| {
                    let mut t = e.transform_up(|x| self.wrap(x, &schema))?;
                    if keys {
                        self.bare(&mut t.data);
                    }
                    Ok(t)
                })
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

impl OpaqueCasts {
    fn wrap(&self, e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
        // One side of the outer query, the other of this one's columns.
        if let Expr::BinaryExpr(b) = &e
            && b.op == Operator::Eq
            && b.left.contains_outer() != b.right.contains_outer()
            && (b.left.contains_outer() || b.left.any_column_refs())
            && (b.right.contains_outer() || b.right.any_column_refs())
        {
            return Ok(self.bare_beside_outer(e));
        }
        if !is_cast_of_a_value(&e) {
            return Ok(Transformed::no(e));
        }
        let (Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field })) = &e else {
            return Ok(Transformed::no(e));
        };
        if keeps_every_value(&expr.get_type(schema)?, field.data_type()) {
            return Ok(Transformed::no(e));
        }
        Ok(Transformed::yes(Expr::ScalarFunction(
            ScalarFunction::new_udf(Arc::clone(&self.0), vec![e]),
        )))
    }

    /// A subquery is decorrelated only where its side of an equality with the outer query is a
    /// column or a cast of one. Neither side is a constant here, so both casts stay bare.
    fn bare_beside_outer(&self, e: Expr) -> Transformed<Expr> {
        let Expr::BinaryExpr(mut b) = e else {
            return Transformed::no(e);
        };
        let left = self.bare(&mut b.left);
        let right = self.bare(&mut b.right);
        let e = Expr::BinaryExpr(b);
        if left || right {
            Transformed::yes(e)
        } else {
            Transformed::no(e)
        }
    }

    /// The cast itself where `e` is a kept cast, and whether it was.
    fn bare(&self, e: &mut Expr) -> bool {
        if let Expr::ScalarFunction(f) = e
            && f.func == self.0
            && let Some(cast) = f.args.pop()
        {
            *e = cast;
            return true;
        }
        false
    }
}

/// A cast of something other than a constant, which is folded before any comparison is rewritten.
fn is_cast_of_a_value(e: &Expr) -> bool {
    let (Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. })) = e else {
        return false;
    };
    let mut inner = expr.as_ref();
    while let Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. }) = inner {
        inner = expr;
    }
    !matches!(inner, Expr::Literal(..))
}

/// Whether DataFusion may take a cast from `from` to `to` off a comparison: the constant moved to
/// `from` then means what it did, or the pair is one DataFusion leaves alone (floats, booleans,
/// nested types, a timestamp or date cut to a coarser one, text parsed as a number).
fn keeps_every_value(from: &DataType, to: &DataType) -> bool {
    use DataType::{Binary, Date32, Date64, Dictionary, FixedSizeBinary, Timestamp};
    match (from, to) {
        _ if from == to => true,
        (Dictionary(_, v), _) => keeps_every_value(v, to),
        (_, Dictionary(_, v)) => keeps_every_value(from, v),
        (Binary, FixedSizeBinary(_)) => false,
        // To a coarser unit DataFusion does not unwrap. To a finer one it moves the constant to the
        // column's unit by truncating it, so `CAST(ts AS TIMESTAMP(0)) = <00:00:00.5>`, which
        // coercion casts back up, would answer for 00:00:00. From microseconds it is left to it:
        // every SQL timestamp constant is typed in nanoseconds and holds whole microseconds, and
        // keeping those casts would read every row group for every time range. A naive
        // timestamp read as local time in a zone (`AT TIME ZONE`) moves the instant.
        (Timestamp(unit, zone), Timestamp(to_unit, to_zone)) => {
            unit > to_unit
                || ((unit == to_unit || *unit >= TimeUnit::Microsecond)
                    && (zone.is_some() || to_zone.as_deref().is_none_or(is_utc)))
        }
        // DataFusion does not unwrap these.
        (Date32 | Date64, Timestamp(..)) | (Timestamp(..), Date32 | Date64) | (Date64, Date32) => {
            true
        }
        _ => match (Number::of(from), Number::of(to)) {
            (Some(from), Some(to)) => to.holds(from),
            _ => true,
        },
    }
}

/// Whether local time in `zone` is the UTC time a naive timestamp is stored as.
fn is_utc(zone: &str) -> bool {
    matches!(zone, "UTC" | "Etc/UTC" | "Z" | "+00:00")
}

/// The values of a type DataFusion compares as numbers.
#[derive(Clone, Copy)]
enum Number {
    Integer { min: i128, max: i128 },
    Decimal { precision: i32, scale: i32 },
}

impl Number {
    fn of(t: &DataType) -> Option<Self> {
        use DataType::*;
        let int = |min: i128, max: i128| Some(Self::Integer { min, max });
        let decimal = |p: &u8, s: &i8| {
            Some(Self::Decimal {
                precision: i32::from(*p),
                scale: i32::from(*s),
            })
        };
        match t {
            Int8 => int(i8::MIN.into(), i8::MAX.into()),
            Int16 => int(i16::MIN.into(), i16::MAX.into()),
            Int32 | Date32 => int(i32::MIN.into(), i32::MAX.into()),
            Int64 | Date64 | Timestamp(..) => int(i64::MIN.into(), i64::MAX.into()),
            UInt8 => int(0, u8::MAX.into()),
            UInt16 => int(0, u16::MAX.into()),
            UInt32 => int(0, u32::MAX.into()),
            UInt64 => int(0, u64::MAX.into()),
            Decimal32(p, s) | Decimal64(p, s) | Decimal128(p, s) => decimal(p, s),
            _ => None,
        }
    }

    fn holds(self, from: Self) -> bool {
        use Number::{Decimal, Integer};
        // The digits of an integer type's largest magnitude.
        let digits = |min: i128, max: i128| max.unsigned_abs().max(min.unsigned_abs()).ilog10() + 1;
        match (from, self) {
            (Integer { min: a, max: b }, Integer { min: c, max: d }) => c <= a && b <= d,
            (Integer { min, max }, Decimal { precision, scale }) => {
                scale >= 0 && precision - scale >= digits(min, max) as i32
            }
            (
                Decimal {
                    precision: p,
                    scale: s,
                },
                Decimal { precision, scale },
            ) => scale >= s && precision - scale >= p - s,
            // `p - s` nines are within the range of an integer with more digits than that.
            (Decimal { precision, scale }, Integer { min, max }) => {
                min < 0 && scale <= 0 && precision - scale < digits(min, max) as i32
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use DataType::*;

    #[test]
    fn a_cast_that_can_change_a_value_is_kept() {
        for (from, to) in [
            (Int64, Int32),
            (Int32, UInt32),
            (UInt64, Int64),
            (Int64, Decimal128(10, 2)),
            (Decimal128(10, 4), Decimal128(10, 2)),
            (Decimal128(10, 2), Decimal128(10, 4)),
            (Decimal128(10, 0), Int32),
            (Decimal128(3, 1), Int32),
            (
                Timestamp(TimeUnit::Second, None),
                Timestamp(TimeUnit::Microsecond, None),
            ),
            (
                Timestamp(TimeUnit::Millisecond, None),
                Timestamp(TimeUnit::Nanosecond, None),
            ),
            (
                Timestamp(TimeUnit::Microsecond, None),
                Timestamp(TimeUnit::Nanosecond, Some("America/New_York".into())),
            ),
        ] {
            assert!(!keeps_every_value(&from, &to), "{from} to {to}");
        }
    }

    #[test]
    fn a_cast_that_keeps_every_value_is_left_to_datafusion() {
        for (from, to) in [
            (Int32, Int64),
            (UInt32, Int64),
            (Int64, Decimal128(20, 0)),
            (UInt64, Decimal128(20, 0)),
            (Decimal128(10, 2), Decimal128(12, 4)),
            (Decimal128(9, 0), Int32),
            (Int32, Utf8),
            (Utf8, Utf8View),
            (Utf8, Int32),
            (Float64, Int32),
            (Date32, Timestamp(TimeUnit::Nanosecond, None)),
            (
                Timestamp(TimeUnit::Microsecond, None),
                Timestamp(TimeUnit::Nanosecond, None),
            ),
            (
                Timestamp(TimeUnit::Nanosecond, None),
                Timestamp(TimeUnit::Microsecond, None),
            ),
            (
                Timestamp(TimeUnit::Microsecond, None),
                Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            ),
            (
                Timestamp(TimeUnit::Microsecond, Some("America/New_York".into())),
                Timestamp(TimeUnit::Microsecond, None),
            ),
        ] {
            assert!(keeps_every_value(&from, &to), "{from} to {to}");
        }
    }
}
