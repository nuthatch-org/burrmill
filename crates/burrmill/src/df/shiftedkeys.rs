//! `ShiftedGroupKeys`: `GROUP BY x, x - 1` groups by `x` and computes `x - 1` from the groups
//! (ClickBench Q36, #433).

use std::sync::Arc;

use datafusion_common::tree_node::Transformed;
use datafusion_common::{Column, Result};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::logical_plan::{Aggregate, Projection, Sort};
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan};
use datafusion_optimizer::optimizer::ApplyOrder;
use datafusion_optimizer::{OptimizerConfig, OptimizerRule};

#[derive(Debug, Default)]
pub struct ShiftedGroupKeys;

/// The key `e` shifts by a literal, if that key is an integer column of `agg`.
fn shifted<'a>(e: &'a Expr, agg: &Aggregate) -> Option<&'a Column> {
    match e {
        Expr::Alias(a) => shifted(&a.expr, agg),
        Expr::ScalarFunction(ScalarFunction { func, args })
            if matches!(func.name(), "checked_add" | "checked_sub") =>
        {
            let [Expr::Column(c), Expr::Literal(..)] = args.as_slice() else {
                return None;
            };
            let is_key = agg
                .group_expr
                .iter()
                .any(|k| matches!(k, Expr::Column(k) if k == c));
            let integer = e.get_type(agg.input.schema()).is_ok_and(|t| t.is_integer());
            (is_key && integer).then_some(c)
        }
        _ => None,
    }
}

/// `agg` without its shifted keys, under a projection that restores its columns.
fn reduce(agg: &Aggregate) -> Result<Option<LogicalPlan>> {
    let keys: Vec<Expr> = agg
        .group_expr
        .iter()
        .filter(|e| shifted(e, agg).is_none())
        .cloned()
        .collect();
    if keys.len() == agg.group_expr.len() {
        return Ok(None);
    }
    let inner = LogicalPlan::Aggregate(Aggregate::try_new(
        Arc::clone(&agg.input),
        keys,
        agg.aggr_expr.clone(),
    )?);
    let mut passed = inner.schema().columns().into_iter();
    let mut exprs = Vec::with_capacity(agg.schema.fields().len());
    for (i, e) in agg.group_expr.iter().enumerate() {
        let (q, f) = agg.schema.qualified_field(i);
        exprs.push(match shifted(e, agg) {
            // The base column is a kept key, so it resolves against the inner aggregate.
            Some(_) => e.clone().unalias().alias_qualified(q.cloned(), f.name()),
            None => Expr::Column(passed.next().expect("a kept key")),
        });
    }
    exprs.extend(passed.map(Expr::Column));
    let out = Projection::try_new(exprs, Arc::new(inner))?;
    Ok(Some(LogicalPlan::Projection(out)))
}

impl OptimizerRule for ShiftedGroupKeys {
    fn name(&self) -> &str {
        "shifted_group_keys"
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
        // Only under a top-k, which reads every group: a shift that overflows must still refuse,
        // and a bare LIMIT or a HAVING would leave some groups uncomputed.
        let LogicalPlan::Sort(sort) = &plan else {
            return Ok(Transformed::no(plan));
        };
        if sort.fetch.is_none() {
            return Ok(Transformed::no(plan));
        }
        let input = match sort.input.as_ref() {
            LogicalPlan::Aggregate(agg) => reduce(agg)?,
            LogicalPlan::Projection(p) => match p.input.as_ref() {
                LogicalPlan::Aggregate(agg) => match reduce(agg)? {
                    Some(restored) => Some(LogicalPlan::Projection(Projection::try_new(
                        p.expr.clone(),
                        Arc::new(restored),
                    )?)),
                    None => None,
                },
                _ => None,
            },
            _ => None,
        };
        Ok(match input {
            Some(input) => Transformed::yes(LogicalPlan::Sort(Sort {
                expr: sort.expr.clone(),
                input: Arc::new(input),
                fetch: sort.fetch,
            })),
            None => Transformed::no(plan),
        })
    }
}
