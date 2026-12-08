//! `OtherKeys`: an `EXISTS` or `NOT EXISTS` of "a row of the same key with another value" joins the
//! key's smallest and largest value, not every row.
//!
//! TPC-H Q21 asks, of `lineitem` against itself, whether an order has a line from another
//! supplier: a semi join and an anti join on `l_orderkey` with `l2.l_suppkey <> l1.l_suppkey`
//! beside it. As hash joins they build on all 60M rows at SF10, which do not fit in 2 GiB, so the
//! sort-merge fallback ([`super::spillingjoins`]) sorted both builds and spilled 900 MB, 2,043 ms
//! against DuckDB's 640. A row of the key has another value exactly when the key's smallest or its
//! largest differs from this row's, so the build side can be the 15M keys with the two.
//!
//! The rows' values compare as the minimum and maximum order them, which a total order does: an
//! integer, date, timestamp or decimal column, of one type on both sides. A null on either side
//! leaves the comparison null in the filter as it does in the `<>`, and `min` and `max` skip the
//! nulls, so a key whose values are all null matches nothing, as before. Only a semi or anti join
//! on columns with nothing beside the `<>` in its filter; any other keeps its plan.
//!
//! Only where the build side is larger than a hash join may hold: the scans under it read more
//! than half of the statement pool, by the catalogue's file sizes, and the budget has somewhere
//! to spill. A smaller one keeps the cheaper join, and an unmeasured one its plan.

use std::sync::Arc;

use datafusion_common::ExprSchema;
use datafusion_common::{Column, NullEquality, Result};
use datafusion_expr::logical_plan::{Aggregate, Join};
use datafusion_expr::{BinaryExpr, Expr, JoinType, LogicalPlan, Operator};
use datafusion_functions_aggregate::min_max::{max, min};
use datafusion_optimizer::optimizer::ApplyOrder;
use datafusion_optimizer::{OptimizerConfig, OptimizerRule};

use datafusion_common::tree_node::Transformed;

const SMALLEST: &str = "__other_smallest";
const LARGEST: &str = "__other_largest";

#[derive(Debug)]
pub struct OtherKeys {
    /// Bytes a build side's files may hold and keep their rows: half the statement pool.
    pub(super) build_bytes: u64,
}

impl OptimizerRule for OtherKeys {
    fn name(&self) -> &str {
        "other_keys"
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
        let LogicalPlan::Join(j) = &plan else {
            return Ok(Transformed::no(plan));
        };
        if !matches!(j.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
            || j.null_equality != NullEquality::NullEqualsNothing
            || j.null_aware
            || j.on.is_empty()
        {
            return Ok(Transformed::no(plan));
        }
        let Some((left, right)) = j.filter.as_ref().and_then(|f| other_value(f, j)) else {
            return Ok(Transformed::no(plan));
        };
        let mut keys = Vec::with_capacity(j.on.len());
        for (_, r) in &j.on {
            let Expr::Column(c) = r else {
                return Ok(Transformed::no(plan));
            };
            keys.push(Expr::Column(c.clone()));
        }
        if !matches!(super::joinedgroups::bytes(&j.right), Some(b) if b > self.build_bytes)
            || !ordered_on_key(&j.right, &j.on)
        {
            return Ok(Transformed::no(plan));
        }
        let groups = Aggregate::try_new(
            Arc::clone(&j.right),
            keys,
            vec![
                min(Expr::Column(right.clone())).alias(SMALLEST),
                max(Expr::Column(right)).alias(LARGEST),
            ],
        )?;
        let groups = Arc::new(LogicalPlan::Aggregate(groups));
        let schema = groups.schema();
        let at = schema.fields().len();
        let (smallest, largest) = (
            Column::from(schema.qualified_field(at - 2)),
            Column::from(schema.qualified_field(at - 1)),
        );
        let differs = |c: Column| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(Expr::Column(c)),
                Operator::NotEq,
                Box::new(Expr::Column(left.clone())),
            ))
        };
        let filter = differs(smallest).or(differs(largest));
        Ok(Transformed::yes(LogicalPlan::Join(Join {
            right: groups,
            filter: Some(filter),
            ..j.clone()
        })))
    }
}

/// The join filter's `<>`, as the left side's column and the right side's, when it is the whole
/// filter and both are of one orderable type.
fn other_value(f: &Expr, j: &Join) -> Option<(Column, Column)> {
    let Expr::BinaryExpr(b) = f else { return None };
    if b.op != Operator::NotEq {
        return None;
    }
    let (Expr::Column(x), Expr::Column(y)) = (b.left.as_ref(), b.right.as_ref()) else {
        return None;
    };
    let on_left = |c: &Column| j.left.schema().has_column(c);
    let on_right = |c: &Column| j.right.schema().has_column(c);
    let (l, r) = if on_left(x) && on_right(y) && !on_right(x) && !on_left(y) {
        (x, y)
    } else if on_left(y) && on_right(x) && !on_right(y) && !on_left(x) {
        (y, x)
    } else {
        return None;
    };
    let (lt, rt) = (
        j.left
            .schema()
            .field_from_column(l)
            .ok()?
            .data_type()
            .clone(),
        j.right
            .schema()
            .field_from_column(r)
            .ok()?
            .data_type()
            .clone(),
    );
    let orderable = lt.is_integer()
        || matches!(
            lt,
            arrow::datatypes::DataType::Date32
                | arrow::datatypes::DataType::Date64
                | arrow::datatypes::DataType::Timestamp(..)
                | arrow::datatypes::DataType::Decimal128(..)
        );
    (lt == rt && orderable).then(|| (l.clone(), r.clone()))
}

/// Whether the build side is one table's rows, filtered, whose files are ordered on the join's
/// one key: the groups are then a streaming group-by ([`super::runninggroups`]), which holds one
/// group, where a hash aggregate would hold all 15M and, past the budget, refuse where the
/// sort-merge join would have spilled.
fn ordered_on_key(right: &LogicalPlan, on: &[(Expr, Expr)]) -> bool {
    let [(_, Expr::Column(key))] = on else {
        return false;
    };
    let mut plan = right;
    loop {
        match plan {
            LogicalPlan::Filter(f) => plan = &f.input,
            LogicalPlan::SubqueryAlias(a) => plan = &a.input,
            LogicalPlan::Projection(p)
                if p.expr.iter().all(|e| matches!(unalias(e), Expr::Column(_))) =>
            {
                plan = &p.input
            }
            LogicalPlan::TableScan(s) => {
                let Ok(t) = datafusion_catalog::default_table_source::source_as_provider(&s.source)
                else {
                    return false;
                };
                let Some(table) = t.downcast_ref::<super::catalog::SegmentTable>() else {
                    return false;
                };
                return super::runninggroups::all_sorted(table.located().1, &key.name);
            }
            _ => return false,
        }
    }
}

fn unalias(e: &Expr) -> &Expr {
    match e {
        Expr::Alias(a) => unalias(&a.expr),
        _ => e,
    }
}
