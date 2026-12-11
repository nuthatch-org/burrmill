//! `JoinedPredicates`: a string column that a query reads above a join only through predicates on
//! its values is replaced by those predicates' answers, computed below the join.
//!
//! TPC-H Q14 joins 76K `lineitem` rows to the 200K rows of `part` for one test, `p_type LIKE
//! 'PROMO%'`, in a `CASE` above the join. As planned, every `p_type` string, two dozen bytes each,
//! is read, repartitioned, gathered and held in the join's table to be tested on the rows the join
//! keeps. Computed below the join, the test leaves one boolean per row to carry, and over a
//! scan of a dictionary-encoded column it is answered once per entry (`DictionaryFilters`).
//!
//! The rule finds a projection or an aggregate whose input is a join, or a projection over a join
//! that passes the column along under its own name. Every use of the column there must be inside
//! a comparison with a literal, `IN` a list of literals, `LIKE` a literal pattern, `IS NULL`,
//! `NOT`, `AND` or `OR` of those, over that column alone. The join itself must not read the
//! column. Each such predicate becomes a column of a projection over that side of the join, and
//! the string column is dropped there.
//!
//! Only on a side whose rows the join does not pad with nulls: both of an inner join, the
//! preserved side of an outer one. A padded row has no column value for the predicate to answer:
//! `x IS NULL` is true above the join and the padded answer would be null. Evaluating a predicate
//! for rows the join drops, or a `CASE` would not have asked, is safe: these cannot fail or have
//! effects.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result};
use datafusion_expr::expr::{InList, Like};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::Projection;
use datafusion_expr::{BinaryExpr, Expr, JoinType, LogicalPlan, Operator};
use datafusion_optimizer::optimizer::ApplyOrder;
use datafusion_optimizer::{OptimizerConfig, OptimizerRule};

#[derive(Debug, Default)]
pub struct JoinedPredicates;

/// The name of a predicate's answer below the join.
const PREFIX: &str = "__joined_predicate";

fn operand(e: &Expr) -> bool {
    matches!(e, Expr::Column(_))
}

fn literal(e: &Expr) -> bool {
    matches!(e, Expr::Literal(..))
}

/// Whether `e` is a predicate made only of what a column's value answers alone.
fn per_value(e: &Expr) -> bool {
    match e {
        Expr::Like(Like { expr, pattern, .. }) => operand(expr) && literal(pattern),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::And | Operator::Or => per_value(left) && per_value(right),
            Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq => {
                (operand(left) && literal(right)) || (literal(left) && operand(right))
            }
            _ => false,
        },
        Expr::InList(InList { expr, list, .. }) => operand(expr) && list.iter().all(literal),
        Expr::Not(x) => per_value(x),
        Expr::IsNull(x) | Expr::IsNotNull(x) => operand(x),
        _ => false,
    }
}

/// The largest predicates in `e` over `c` alone, or `None` if `e` reads `c` otherwise.
fn predicates(e: &Expr, c: &Column, out: &mut Vec<Expr>) -> Result<bool> {
    let mut other = false;
    e.apply(|x| {
        if matches!(x, Expr::Column(y) if y == c) {
            other = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        if per_value(x) && x.column_refs().iter().all(|y| *y == c) {
            if !out.contains(x) {
                out.push(x.clone());
            }
            return Ok(TreeNodeRecursion::Jump);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(!other)
}

fn subquery(e: &Expr) -> bool {
    e.exists(|x| {
        Ok(matches!(
            x,
            Expr::ScalarSubquery(_)
                | Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::SetComparison(_)
        ))
    })
    .unwrap_or(true)
}

impl OptimizerRule for JoinedPredicates {
    fn name(&self) -> &str {
        "joined_predicates"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        match &plan {
            LogicalPlan::Projection(_) => {}
            LogicalPlan::Aggregate(a)
                if !a
                    .group_expr
                    .iter()
                    .any(|g| matches!(g, Expr::GroupingSet(_))) => {}
            _ => return Ok(Transformed::no(plan)),
        }
        let input = Arc::new(plan.inputs()[0].clone());
        let (mid, join_plan) = match input.as_ref() {
            LogicalPlan::Join(_) => (None, Arc::clone(&input)),
            LogicalPlan::Projection(p) if matches!(p.input.as_ref(), LogicalPlan::Join(_)) => {
                (Some(p), Arc::clone(&p.input))
            }
            _ => return Ok(Transformed::no(plan)),
        };
        let LogicalPlan::Join(join) = join_plan.as_ref() else {
            return Ok(Transformed::no(plan));
        };
        if join.null_aware {
            return Ok(Transformed::no(plan));
        }
        let sides = match join.join_type {
            JoinType::Inner => [true, true],
            JoinType::Left => [true, false],
            JoinType::Right => [false, true],
            _ => return Ok(Transformed::no(plan)),
        };
        let exprs = plan.expressions();
        if exprs.iter().any(subquery) || mid.is_some_and(|m| m.expr.iter().any(subquery)) {
            return Ok(Transformed::no(plan));
        }
        let mut held: HashSet<Column> = HashSet::new();
        for e in join
            .on
            .iter()
            .flat_map(|(l, r)| [l, r])
            .chain(join.filter.as_ref())
        {
            held.extend(e.column_refs().into_iter().cloned());
        }

        // Per side: each column replaced, with its predicates.
        let mut found: [Vec<(Column, Vec<Expr>)>; 2] = [vec![], vec![]];
        for (s, side) in [&join.left, &join.right].into_iter().enumerate() {
            if !sides[s] {
                continue;
            }
            for (q, f) in side.schema().iter() {
                if !matches!(
                    f.data_type(),
                    DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
                ) {
                    continue;
                }
                let c = Column::new(q.cloned(), f.name());
                if held.contains(&c) {
                    continue;
                }
                if let Some(m) = mid {
                    let bare = m
                        .expr
                        .iter()
                        .filter(|e| matches!(e, Expr::Column(x) if *x == c))
                        .count();
                    let elsewhere = m.expr.iter().any(|e| {
                        !matches!(e, Expr::Column(x) if *x == c) && e.column_refs().contains(&c)
                    });
                    if bare != 1 || elsewhere {
                        continue;
                    }
                }
                let mut preds = vec![];
                let mut only = true;
                for e in &exprs {
                    only &= predicates(e, &c, &mut preds)?;
                }
                if only && !preds.is_empty() {
                    found[s].push((c, preds));
                }
            }
        }
        if found.iter().all(Vec::is_empty) {
            return Ok(Transformed::no(plan));
        }

        let name =
            |c: &Column, k: usize| format!("{PREFIX}_{}_{k}", c.flat_name().replace('.', "_"));
        let mut inputs = vec![Arc::clone(&join.left), Arc::clone(&join.right)];
        for (s, cols) in found.iter().enumerate() {
            if cols.is_empty() {
                continue;
            }
            let side = &inputs[s];
            let mut proj: Vec<Expr> = side
                .schema()
                .iter()
                .map(|(q, f)| Column::new(q.cloned(), f.name()))
                .filter(|c| !cols.iter().any(|(x, _)| x == c))
                .map(Expr::Column)
                .collect();
            for (c, preds) in cols {
                for (k, p) in preds.iter().enumerate() {
                    proj.push(p.clone().alias(name(c, k)));
                }
            }
            inputs[s] = Arc::new(LogicalPlan::Projection(Projection::try_new(
                proj,
                Arc::clone(side),
            )?));
        }
        let new_join = join_plan.with_new_exprs(
            join_plan.expressions(),
            inputs.into_iter().map(Arc::unwrap_or_clone).collect(),
        )?;
        let all: Vec<&(Column, Vec<Expr>)> = found.iter().flatten().collect();
        let new_input = match mid {
            None => new_join,
            Some(m) => {
                let mut out = vec![];
                for e in &m.expr {
                    match all
                        .iter()
                        .find(|(c, _)| matches!(e, Expr::Column(x) if x == c))
                    {
                        Some((c, preds)) => out.extend(
                            (0..preds.len()).map(|k| Expr::Column(Column::from_name(name(c, k)))),
                        ),
                        None => out.push(e.clone()),
                    }
                }
                LogicalPlan::Projection(Projection::try_new(out, Arc::new(new_join))?)
            }
        };
        let preserver = NamePreserver::new(&plan);
        let new_exprs = exprs
            .into_iter()
            .map(|e| {
                let saved = preserver.save(&e);
                let e = e
                    .transform_down(|x| {
                        for (c, preds) in &all {
                            if let Some(k) = preds.iter().position(|p| *p == x) {
                                return Ok(Transformed::new(
                                    Expr::Column(Column::from_name(name(c, k))),
                                    true,
                                    TreeNodeRecursion::Jump,
                                ));
                            }
                        }
                        Ok(Transformed::no(x))
                    })?
                    .data;
                Ok(saved.restore(e))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Transformed::yes(
            plan.with_new_exprs(new_exprs, vec![new_input])?,
        ))
    }
}
