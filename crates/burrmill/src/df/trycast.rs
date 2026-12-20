//! `OpaqueTryCasts`: a `TRY_CAST` that can drop a value is not peeled off a comparison.
//!
//! DataFusion's `unwrap_cast_in_comparison` rewrites `TRY_CAST(a AS TINYINT) > 50` to `a > 50`,
//! which answers for the values the cast turned to NULL (128, 200, 300). Such a cast, in a
//! comparison with a constant or an `IN` list, is read through `maybe_null`, which the rewrite does
//! not see through. A cast that keeps every value (to a wider integer) is left to it.

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result};
use datafusion_expr::expr::{InList, ScalarFunction};
use datafusion_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, ScalarUDF, TryCast};
use datafusion_optimizer::analyzer::AnalyzerRule;

#[derive(Debug)]
pub struct OpaqueTryCasts(Arc<ScalarUDF>);

impl Default for OpaqueTryCasts {
    fn default() -> Self {
        Self(super::nullsub::NullableSubqueries::default().udf())
    }
}

impl AnalyzerRule for OpaqueTryCasts {
    fn name(&self) -> &str {
        "opaque_try_casts"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        super::dag::transform_up(plan, |p, _| {
            if !super::dag::holds(&p, shape) {
                return Ok(Transformed::no(p));
            }
            let schema = super::dag::input_schema(&p);
            let names_matter = matches!(
                p,
                LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_)
            );
            let t = p.map_expressions(|e| {
                super::dag::keeping_name(e, names_matter, |e| {
                    e.transform_up(|x| self.wrap(x, &schema))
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

impl OpaqueTryCasts {
    fn wrap(&self, e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
        let opaque = |x: &Expr| -> Result<Option<Expr>> {
            let Expr::TryCast(TryCast { expr, field }) = x else {
                return Ok(None);
            };
            if keeps_every_value(&expr.get_type(schema)?, field.data_type()) {
                return Ok(None);
            }
            Ok(Some(Expr::ScalarFunction(ScalarFunction::new_udf(
                Arc::clone(&self.0),
                vec![x.clone()],
            ))))
        };
        match e {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) if op.supports_propagation() => {
                let (l, r) = match (left.as_ref(), right.as_ref()) {
                    (x @ Expr::TryCast(_), Expr::Literal(..)) => (opaque(x)?, None),
                    (Expr::Literal(..), x @ Expr::TryCast(_)) => (None, opaque(x)?),
                    _ => (None, None),
                };
                if l.is_none() && r.is_none() {
                    return Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
                        left,
                        op,
                        right,
                    })));
                }
                Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                    left: l.map_or(left, Box::new),
                    op,
                    right: r.map_or(right, Box::new),
                })))
            }
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => match opaque(&expr)? {
                Some(w) => Ok(Transformed::yes(Expr::InList(InList {
                    expr: Box::new(w),
                    list,
                    negated,
                }))),
                None => Ok(Transformed::no(Expr::InList(InList {
                    expr,
                    list,
                    negated,
                }))),
            },
            e => Ok(Transformed::no(e)),
        }
    }
}

fn shape(e: &Expr) -> bool {
    match e {
        Expr::BinaryExpr(b) => {
            b.op.supports_propagation()
                && (matches!(b.left.as_ref(), Expr::TryCast(_))
                    || matches!(b.right.as_ref(), Expr::TryCast(_)))
        }
        Expr::InList(i) => matches!(i.expr.as_ref(), Expr::TryCast(_)),
        _ => false,
    }
}

/// Whether a cast from `from` to `to` turns no value to NULL: the same type, or an integer to an
/// integer type holding its whole range.
fn keeps_every_value(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return true;
    }
    let range = |t: &DataType| -> Option<(i128, i128)> {
        Some(match t {
            DataType::Int8 => (i8::MIN.into(), i8::MAX.into()),
            DataType::Int16 => (i16::MIN.into(), i16::MAX.into()),
            DataType::Int32 => (i32::MIN.into(), i32::MAX.into()),
            DataType::Int64 => (i64::MIN.into(), i64::MAX.into()),
            DataType::UInt8 => (0, u8::MAX.into()),
            DataType::UInt16 => (0, u16::MAX.into()),
            DataType::UInt32 => (0, u32::MAX.into()),
            DataType::UInt64 => (0, u64::MAX.into()),
            _ => return None,
        })
    };
    match (range(from), range(to)) {
        (Some((a, b)), Some((c, d))) => c <= a && b <= d,
        _ => false,
    }
}
