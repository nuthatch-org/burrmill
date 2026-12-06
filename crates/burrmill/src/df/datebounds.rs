//! `DateBounds`: `CAST(date AS TIMESTAMP_NS) < <midnight>` as `date < <that day>`.
//!
//! `date '1994-01-01' + interval '1' year` is folded to a nanosecond timestamp, so Q6's
//! `l_shipdate < ...` casts every `l_shipdate` it meets to nanoseconds before it compares, and
//! the Parquet pruning predicate casts the statistics too. A timestamp that is a whole number
//! of days compares with a date as that day does, so the cast is dropped and the literal made a
//! date. A timestamp inside a day is left alone: its day is not what the comparison asks.

use arrow::datatypes::{DataType, TimeUnit};
use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result, ScalarValue};
use datafusion_expr::{BinaryExpr, Cast, Expr, ExprSchemable, LogicalPlan, Operator};
use datafusion_optimizer::optimizer::ApplyOrder;
use datafusion_optimizer::{OptimizerConfig, OptimizerRule};

const NANOS_PER_DAY: i64 = 86_400_000_000_000;

#[derive(Debug, Default)]
pub struct DateBounds;

impl OptimizerRule for DateBounds {
    fn name(&self) -> &str {
        "date_bounds"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // A filter above its input, or one already in the scan it was pushed to.
        let schema = match &plan {
            LogicalPlan::Filter(f) => Arc::clone(f.input.schema()),
            LogicalPlan::TableScan(s) => Arc::clone(&s.projected_schema),
            _ => return Ok(Transformed::no(plan)),
        };
        plan.map_expressions(|e| e.transform_up(|e| fold(e, &schema)))
    }
}

fn is_comparison(op: Operator) -> bool {
    matches!(
        op,
        Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::Eq
            | Operator::NotEq
    )
}

/// The day a nanosecond literal is midnight of, if it is.
fn whole_day(e: &Expr) -> Option<i32> {
    let Expr::Literal(ScalarValue::TimestampNanosecond(Some(ns), None), _) = e else {
        return None;
    };
    (ns % NANOS_PER_DAY == 0).then(|| i32::try_from(ns / NANOS_PER_DAY).ok())?
}

/// The date a `CAST(date AS TIMESTAMP_NS)` casts, with no time zone.
fn cast_date<'a>(e: &'a Expr, schema: &DFSchema) -> Option<&'a Expr> {
    let Expr::Cast(Cast { expr, field }) = e else {
        return None;
    };
    (field.data_type() == &DataType::Timestamp(TimeUnit::Nanosecond, None)).then_some(())?;
    (expr.get_type(schema).ok()? == DataType::Date32).then_some(expr.as_ref())
}

fn fold(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = &e else {
        return Ok(Transformed::no(e));
    };
    if !is_comparison(*op) {
        return Ok(Transformed::no(e));
    }
    let date = |c: &Expr, l: &Expr| -> Option<(Expr, Expr)> {
        let col = cast_date(c, schema)?;
        let day = whole_day(l)?;
        Some((
            col.clone(),
            Expr::Literal(ScalarValue::Date32(Some(day)), None),
        ))
    };
    if let Some((col, lit)) = date(left, right) {
        return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(col),
            *op,
            Box::new(lit),
        ))));
    }
    if let Some((col, lit)) = date(right, left) {
        return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(lit),
            *op,
            Box::new(col),
        ))));
    }
    Ok(Transformed::no(e))
}
