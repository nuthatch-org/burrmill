//! Names `rewrite_set_comparison` would change, kept.
//!
//! DataFusion's `RewriteSetComparison` turns `x op ANY/ALL (subquery)` into a CASE over EXISTS
//! subqueries, a different expression whose printed name is no longer the projection's field name.
//! `OptimizeProjections`, later in the same pass, rebuilds the schema from the new expressions and
//! the optimizer's schema invariant fails because the names differ. Alias such an expression to
//! its own name before the rule runs, so the rule can run on a projection and the answer keeps
//! its column name.

use std::sync::Arc;

use datafusion_common::Result;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_expr::expr::GroupingSet;
use datafusion_expr::{Expr, LogicalPlan};
use datafusion_optimizer::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

#[derive(Debug)]
pub(super) struct SetComparisonNames(Arc<dyn OptimizerRule + Send + Sync>);

impl SetComparisonNames {
    pub(super) fn around(inner: Arc<dyn OptimizerRule + Send + Sync>) -> Arc<Self> {
        Arc::new(Self(inner))
    }
}

impl OptimizerRule for SetComparisonNames {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.0.apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let plan = super::dag::transform_up(plan, |p, _| {
            let derived = matches!(
                p,
                LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_)
            );
            if !derived || !super::dag::holds(&p, |e| matches!(e, Expr::SetComparison(_))) {
                return Ok(Transformed::no(p));
            }
            let t = p.map_expressions(|e| {
                let has = e.exists(|x| Ok(matches!(x, Expr::SetComparison(_))))?;
                Ok(match has {
                    false => Transformed::no(e),
                    true => Transformed::yes(alias_set_comparison(e)),
                })
            })?;
            if !t.transformed {
                return Ok(t);
            }
            Ok(Transformed::yes(t.data.recompute_schema()?))
        })?;
        self.0.rewrite(plan.data, config)
    }
}

/// `e` aliased to the name it already has, when it is not already aliased or a grouping set whose
/// members cannot take an alias (their own members are aliased instead).
fn alias_set_comparison(e: Expr) -> Expr {
    match e {
        Expr::Alias(_) => e,
        Expr::GroupingSet(g) => {
            use GroupingSet::*;
            let map = |v: Vec<Expr>| v.into_iter().map(alias_set_comparison).collect::<Vec<_>>();
            match g {
                Rollup(v) => Expr::GroupingSet(Rollup(map(v))),
                Cube(v) => Expr::GroupingSet(Cube(map(v))),
                GroupingSets(sets) => {
                    Expr::GroupingSet(GroupingSets(sets.into_iter().map(map).collect()))
                }
            }
        }
        e => {
            let name = e.schema_name().to_string();
            e.alias(name)
        }
    }
}
