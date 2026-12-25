//! `SpillingJoins`: under a budget that may spill, a hash join whose build side may not fit is a
//! sort-merge join.
//!
//! DataFusion's hash join holds its whole build side in memory and cannot spill it; its sort-merge
//! join reads two inputs sorted on the keys, which an external sort spills, and spills the one key
//! group it buffers. TPC-H Q21 at SF10 builds two partitioned hash joins on `lineitem`'s 60 million
//! rows, its `EXISTS` and its `NOT EXISTS`, and was refused at the 1,792 MB a 2 GiB budget's
//! statements may hold, every byte of it in `HashJoinInput`, with a spill directory set or not
//! (#383).
//!
//! A build side's rows are known only where the segments' footers count them; the bytes its scans
//! read from disk, every column, are known ([`super::smallinputs::bytes_read`]), and are a rough
//! measure. That is what this rule goes by, with one addition: an inner join whose build side
//! [`super::buildside`] placed by the footers' row counts, which say it holds a fraction of the
//! probe side's rows though its files are the larger, also fits when its counted rows at a guessed
//! width are under the same limit ([`super::cardinality`]). Any other join is decided by the bytes
//! alone, as before the counts existed.
//! At SF10 Q21's `orders` side, 647 MB of files filtered to one column, is built in 192 MB
//! (`build_mem_used`), and Q18's, the same files at four columns unfiltered, in 193 MB in each of
//! eight partitions. So a build side whose files hold more than half the statement pool, or that
//! cannot be measured, gets the join that can spill, and one under that keeps its hash join, faster
//! wherever it fits. Q18's is under, and fits as it did without a spill directory.
//!
//! A build side grouped by an aggregate keeps its hash join too. Its rows are groups, which the
//! files do not measure: Q18's `IN` builds on 624 of the 15 million orders it groups `lineitem`'s
//! 2.4 GB into, those whose quantity passes its `HAVING`. And the aggregate spills by itself. As a
//! sort-merge join, Q18 under 2 GiB was refused: its sorts could get no batch beside what its other
//! join had built.
//!
//! A filter under the build side counts for what it keeps, roughly. TPC-H Q12 builds on `lineitem`,
//! 2.5 GB of files at SF10, under a ship mode, two dates compared with each other and a year of
//! receipt dates. Sized by its files it became a sort-merge join, which sorts `orders` whole as
//! well and held 656 MiB in the pool against 25 MiB as a hash join, and ran about twice as long.
//! A column compared with a literal for equality is taken to keep a tenth of the rows, and one
//! compared for order, with a literal or with another column, a half; any other predicate keeps
//! them all, so a guess can only come from those. Q21's `NOT EXISTS` builds on `lineitem` kept by
//! one comparison of two of its columns, a half of 2.5 GB, still over the limit, and stays a
//! sort-merge join.
//!
//! TPC-H Q21's two joins are a `<>` against other rows of one key, which [`super::otherkeys`]
//! joins to the key's smallest and largest value instead, where the files are in key order; the
//! sort-merge join here is for every other build side, and for those that are not in order.
//!
//! The rule is placed only for a budget with a spill directory; without one a sort-merge join could
//! only refuse later, and plans stay as they were. It runs straight after the choice of build
//! sides, so the sorts and repartitions the sort-merge join needs are placed by the passes after
//! it. A null-aware anti join, `NOT IN` over a nullable column, stays a hash join, since the
//! sort-merge join does not keep its semantics; so does one whose build side is the few rows a
//! limit kept ([`super::sharing::few_rows`]).
//!
//! The sort-merge join is given its condition with the left side's columns first
//! ([`left_columns_first`]): DataFusion 55's reads them in that order whatever order the condition
//! names, and the condition of a join whose sides were swapped names the right side's first.

use std::sync::Arc;

use datafusion_common::{JoinSide, Result, internal_err};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::aggregates::AggregateExec;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::joins::utils::JoinFilter;
use datafusion_physical_plan::joins::{HashJoinExec, SortMergeJoinExec};
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_session::PhysicalOptimizerRule;

use super::sharing::few_rows;
use super::smallinputs::measure;

#[derive(Debug)]
pub(super) struct SpillingJoins {
    /// Bytes a build side's files may hold and keep its hash join: half the statement pool.
    pub(super) build_bytes: u64,
}

impl SpillingJoins {
    /// For a statement pool of `pool_bytes`.
    pub(super) fn new(pool_bytes: usize) -> Self {
        Self {
            build_bytes: pool_bytes as u64 / 2,
        }
    }

    /// Whether the build side of a join also fits by the rows the footers give it
    /// ([`super::cardinality`]) at a guessed width, `counted` where [`super::buildside`] placed it
    /// by those rows.
    fn fits(&self, build: &Arc<dyn ExecutionPlan>, counted: bool) -> bool {
        few_rows(build)
            || grouped(build)
            || measure(build, &kept).is_some_and(|b| b <= self.build_bytes)
            || counted
                && super::cardinality::estimate(build)
                    .is_some_and(|e| e.stats && e.bytes(build) <= self.build_bytes)
    }
}

/// `filter` over the same rows, its columns listed left side first.
///
/// DataFusion 55's sort-merge join hands an inner or outer join's condition all of its left
/// columns and then all of its right ones (`get_filter_columns`), not in the order
/// `column_indices` lists them. A swapped join lists a right column before a left one, and
/// `a.s < b.s` was answered as `b.s < a.s`, with no error. DataFusion 56 follows the list.
fn left_columns_first(filter: &JoinFilter) -> Result<JoinFilter> {
    let indices = filter.column_indices();
    // `order[new]` is the column's old place.
    let mut order: Vec<usize> = (0..indices.len()).collect();
    order.sort_by_key(|&i| indices[i].side != JoinSide::Left);
    let expression = Arc::clone(filter.expression())
        .transform_up(|e| {
            let Some(c) = e.downcast_ref::<Column>() else {
                return Ok(Transformed::no(e));
            };
            let Some(new) = order.iter().position(|&old| old == c.index()) else {
                return internal_err!("a join condition reads a column it does not list");
            };
            Ok(Transformed::yes(
                Arc::new(Column::new(c.name(), new)) as Arc<dyn PhysicalExpr>
            ))
        })?
        .data;
    Ok(JoinFilter::new(
        expression,
        order.iter().map(|&i| indices[i].clone()).collect(),
        Arc::new(filter.schema().project(&order)?),
    ))
}

/// The fraction of its input's rows `p` is taken to answer: a filter's, and all of them for any
/// other operator.
fn kept(p: &dyn ExecutionPlan) -> f64 {
    p.downcast_ref::<FilterExec>()
        .map_or(1.0, |f| selectivity(f.predicate()))
}

/// The fraction of rows a predicate is taken to keep. The guesses of a run of conjuncts multiply,
/// down to a thousandth, since a guess is not a count.
fn selectivity(e: &Arc<dyn PhysicalExpr>) -> f64 {
    let Some(b) = e.downcast_ref::<BinaryExpr>() else {
        return 1.0;
    };
    let (l, r) = (b.left(), b.right());
    let against_literal =
        (l.is::<Column>() && r.is::<Literal>()) || (l.is::<Literal>() && r.is::<Column>());
    let between_columns = l.is::<Column>() && r.is::<Column>();
    match b.op() {
        Operator::And => (selectivity(l) * selectivity(r)).max(0.001),
        Operator::Or => (selectivity(l) + selectivity(r)).min(1.0),
        Operator::Eq if against_literal => 0.1,
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
            if against_literal || between_columns =>
        {
            0.5
        }
        _ => 1.0,
    }
}

/// Whether an aggregate's groups are what `p` answers rows from.
fn grouped(p: &Arc<dyn ExecutionPlan>) -> bool {
    p.is::<AggregateExec>()
        || p.is::<super::runninggroups::RunningGroupsExec>()
        || p.children().into_iter().any(grouped)
}

impl PhysicalOptimizerRule for SpillingJoins {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|p| {
            let Some(j) = p.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(p));
            };
            if j.null_aware
                || j.on().is_empty()
                || self.fits(j.left(), super::buildside::built_by_rows(j))
            {
                return Ok(Transformed::no(p));
            }
            let smj: Arc<dyn ExecutionPlan> = Arc::new(SortMergeJoinExec::try_new(
                Arc::clone(j.left()),
                Arc::clone(j.right()),
                j.on().to_vec(),
                j.filter().map(left_columns_first).transpose()?,
                *j.join_type(),
                vec![Default::default(); j.on().len()],
                j.null_equality(),
            )?);
            // Both answer the join's columns in the same order; the hash join's own projection,
            // pushed into it, is put back above.
            if smj.schema().fields() != j.join_schema().fields() {
                return Ok(Transformed::no(p));
            }
            let out = match &j.projection {
                None => smj,
                Some(cols) => {
                    let schema = smj.schema();
                    let exprs: Vec<_> = cols
                        .iter()
                        .map(|&i| {
                            let name = schema.field(i).name().clone();
                            (
                                Arc::new(Column::new(&name, i))
                                    as Arc<dyn datafusion_physical_expr::PhysicalExpr>,
                                name,
                            )
                        })
                        .collect();
                    Arc::new(ProjectionExec::try_new(exprs, smj)?)
                }
            };
            Ok(Transformed::yes(out))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "spilling_joins"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
