//! Rules that look first, and leave a plan alone that holds nothing they act on.
//!
//! `eliminate_join`, `extract_leaf_expressions` and `rewrite_set_comparison` changed no plan in the
//! corpus probe of #348 and cost some 16 µs a statement between them, in walks that rebuild
//! nothing. Each acts only on one kind of node or expression, so a read for that kind decides
//! whether the walk is worth making.
//!
//! Many analyzer rules are the same: each acts on one kind of node or expression, and walking to
//! find none moves and rebuilds every node. [`analyzer`] reads for the trigger first. A debug build
//! runs the rule it skipped all the same and asserts the plan came back as it was, so a trigger
//! narrower than its rule fails the tests.

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion_expr::{Cast, Expr, ExpressionPlacement, LogicalPlan, Operator, TryCast};
use datafusion_optimizer::optimizer::ApplyOrder;
use datafusion_optimizer::{AnalyzerRule, OptimizerConfig, OptimizerRule};

type Rule = Arc<dyn OptimizerRule + Send + Sync>;

/// `rule`, gated, where it is one of the three; any other rule as it was.
pub(super) fn gated(rule: Rule) -> Rule {
    let trigger: fn(&LogicalPlan) -> bool = match rule.name() {
        // Rewrites a join, and only a join.
        "eliminate_join" => |p| matches!(p, LogicalPlan::Join(_)),
        // An expression the rule moves towards the leaves.
        "extract_leaf_expressions" => |p| {
            super::dag::holds(p, |e| {
                e.placement() == ExpressionPlacement::MoveTowardsLeafNodes
            })
        },
        "rewrite_set_comparison" => {
            |p| super::dag::holds(p, |e| matches!(e, Expr::SetComparison(_)))
        }
        _ => return rule,
    };
    Arc::new(Gated { rule, trigger })
}

#[derive(Debug)]
struct Gated {
    rule: Rule,
    trigger: fn(&LogicalPlan) -> bool,
}

impl OptimizerRule for Gated {
    fn name(&self) -> &str {
        self.rule.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.rule.apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // The plan, and the plans inside its expressions, which each of the three also walks.
        if any_node(&plan, self.trigger)? {
            self.rule.rewrite(plan, config)
        } else {
            Ok(Transformed::no(plan))
        }
    }
}

/// Whether `trigger` holds for any node of `plan` or of the subqueries in its expressions.
fn any_node(plan: &LogicalPlan, trigger: fn(&LogicalPlan) -> bool) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|p| {
        found = trigger(p);
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

type Analyzing = Arc<dyn AnalyzerRule + Send + Sync>;

/// A subquery, as an expression or as a lateral join's input.
fn subquery(p: &LogicalPlan) -> bool {
    matches!(p, LogicalPlan::Subquery(_))
        || super::dag::holds(p, |e| {
            matches!(
                e,
                Expr::Exists(_)
                    | Expr::InSubquery(_)
                    | Expr::SetComparison(_)
                    | Expr::ScalarSubquery(_)
            )
        })
}

fn scalar_subquery(p: &LogicalPlan) -> bool {
    super::dag::holds(p, |e| matches!(e, Expr::ScalarSubquery(_)))
}

fn aggregate(p: &LogicalPlan) -> bool {
    matches!(p, LogicalPlan::Aggregate(_))
}

fn filter(p: &LogicalPlan) -> bool {
    matches!(p, LogicalPlan::Filter(_))
}

fn cast(p: &LogicalPlan) -> bool {
    super::dag::holds(p, |e| matches!(e, Expr::Cast(_) | Expr::TryCast(_)))
}

/// `rule`, gated, where what it acts on can be read off a node; any other rule as it was.
///
/// `values_floats` stays as it was: its plain walk is the first to copy the nodes the plan shares
/// with the caller's, and the walks after it were written against a plan of its own.
pub(super) fn analyzer(rule: Analyzing) -> Analyzing {
    let trigger: fn(&LogicalPlan) -> bool = match rule.name() {
        "nullable_subqueries"
        | "single_row_subqueries"
        | "total_of_groups"
        | "non_equi_correlation" => scalar_subquery,
        "latest_correlation" => subquery,
        "subqueries_below_aggregates" => |p| aggregate(p) && subquery(p),
        "keyed_correlation" => {
            |p| matches!(p, LogicalPlan::Filter(f) if f.predicate.contains_outer())
        }
        "distinct_rows" | "distinct_split" | "nullable_grouping_sets" | "fold_substitution" => {
            aggregate
        }
        "top_per_group" | "partition_extreme" => filter,
        "recursive_types" => |p| matches!(p, LogicalPlan::RecursiveQuery(_)),
        "checked_shifts" => |p| {
            super::dag::holds(p, |e| {
                matches!(e, Expr::BinaryExpr(b) if matches!(
                    b.op,
                    Operator::BitwiseShiftLeft | Operator::BitwiseShiftRight
                ))
            })
        },
        "fast_text_casts" | "opaque_try_casts" => cast,
        "duck_doubles" => |p| {
            super::dag::holds(p, |e| {
                matches!(e, Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })
                    if field.data_type() == &DataType::Float64)
            })
        },
        "move_constants" => |p| super::dag::holds(p, super::constants::could_move),
        _ => return rule,
    };
    Arc::new(GatedAnalyzer { rule, trigger })
}

#[derive(Debug)]
struct GatedAnalyzer {
    rule: Analyzing,
    trigger: fn(&LogicalPlan) -> bool,
}

impl AnalyzerRule for GatedAnalyzer {
    fn name(&self) -> &str {
        self.rule.name()
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        // An extension may hold plans that are not its inputs, as the shared definitions are, so
        // one is never read past.
        let mut found = false;
        plan.apply_with_subqueries(|p| {
            found = matches!(p, LogicalPlan::Extension(_)) || (self.trigger)(p);
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        if found {
            return self.rule.analyze(plan, config);
        }
        #[cfg(debug_assertions)]
        {
            let after = self.rule.analyze(plan.clone(), config)?;
            assert_eq!(
                after,
                plan,
                "{} changes a plan its gate passes over",
                self.name()
            );
        }
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_expr::{LogicalPlanBuilder, lit};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug, Default)]
    struct Counted(AtomicUsize);

    impl AnalyzerRule for Counted {
        fn name(&self) -> &str {
            "top_per_group"
        }

        fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(plan)
        }
    }

    #[test]
    fn an_analyzer_rule_runs_where_its_trigger_is_and_inside_a_subquery() -> Result<()> {
        let counted = Arc::new(Counted::default());
        let gated = analyzer(Arc::clone(&counted) as Analyzing);
        let config = ConfigOptions::default();
        let filtered = LogicalPlanBuilder::empty(true).filter(lit(true))?.build()?;
        let inner = LogicalPlanBuilder::empty(true)
            .project(vec![datafusion_expr::exists(Arc::new(filtered.clone()))])?
            .build()?;
        for plan in [filtered, inner] {
            let before = counted.0.load(Ordering::Relaxed);
            gated.analyze(plan, &config)?;
            assert_eq!(counted.0.load(Ordering::Relaxed), before + 1);
        }
        // Passed over in release; a debug build runs it to check the gate.
        let before = counted.0.load(Ordering::Relaxed);
        gated.analyze(LogicalPlanBuilder::empty(true).build()?, &config)?;
        let expected = before + usize::from(cfg!(debug_assertions));
        assert_eq!(counted.0.load(Ordering::Relaxed), expected);
        Ok(())
    }
}
