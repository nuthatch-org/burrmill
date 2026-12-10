//! `BuildOnSmaller`: a hash join builds its table on the input that reads less from disk.
//!
//! DataFusion builds on the left input, the first table written, and swaps only when statistics say
//! the left is larger; statistics are off here. The QoS nest writes its 2.5 GB of rows first and
//! joins three small tables to them, so each of three nested joins held every row of the large one:
//! 60 GB and killed where DuckDB answers in 512 MB. The catalogue knows what each scan reads, as
//! [`super::smallinputs`] already uses, and that is enough to choose. Swapping is DataFusion's own
//! `swap_inputs`, which `JoinSelection` uses, so no answer changes; it runs straight after that
//! rule, before repartitions and dynamic filters are placed on the join's children. Semi and anti
//! joins hold their build side the same way, so they swap too; a null-aware anti join cannot.
//!
//! A filter keeps part of what its scan reads, and the build side holds only what it keeps: Q12
//! filters `lineitem` to 310.8K of its 60M rows at SF10 and joins `orders` to them, and on bytes
//! read alone the join built on all 15M orders, a 930 MB table, where DuckDB builds on the lineitem
//! rows (#433). Without statistics a filter's share is guessed from its predicate as System R did
//! ([`kept`]): a tenth for an equality, a third for a range on a column or a comparison of two, the
//! two bounds of one column's range counted once. A predicate it cannot read keeps everything, so a
//! side is never taken to be smaller than it reads on a guess it did not make. The guess overrides
//! the bytes read only where it is decisive ([`builds_larger`]); Q12's lineitem is guessed at a
//! 36th of its orders at SF10. Taking every filter to keep DataFusion's default 20% was tried and
//! not kept: it built Q13's join on the 15M orders of a `NOT LIKE` rather than on 1.5M customers,
//! and Q7's on two years of `lineitem` rather than on the orders.
//!
//! Where the guess overrode the bytes, an inner join also collects its build side, being guessed
//! small. Partitioned, its dynamic filter on the probe's scan is a `CASE` over each row's
//! repartition hash: in Q12 at SF10 2.37 s of the `orders` scan's CPU against 0.30 s collected,
//! one `EXPLAIN ANALYZE` each at a 1-minute load of 50.
//!
//! A semi join is collected too where its build side is guessed to keep at most an eighth of what
//! its probe side reads ([`filters_probe`]). Q4 builds on the 573.7K orders of one quarter and
//! probes all 60M `lineitem` rows; partitioned, the `CASE` its dynamic filter put in that scan cost
//! 1.77 s of row-filter CPU at SF10, against 0.39 s collected (#433). A semi join holds only its
//! build side's rows or keys, so collecting it moves no more into memory than partitioning did.
//!
//! An inner join is collected where its build side is filtered and guessed to keep at most a 64th
//! of what its probe side does ([`filtered_far_smaller`]), though the bytes read already chose that
//! side. Q8 builds on the 13.45K parts of one type and probes all 60M `lineitem` rows at SF10;
//! partitioned, the `CASE` its dynamic filter put in that scan cost 4.29 s of row-filter CPU, the
//! most of any operator in the query, against 0.81 s collected (#433). A 16th also collected Q3's
//! customers of one segment and Q19's parts, and Q19 was slower in the one round that compared it;
//! an unfiltered side is left to the next rule.
//!
//! An unfiltered build side is collected where it reads at most a 16th of what its probe side reads
//! and a join above probes on one of its columns ([`filtered_from_above`]): that join's dynamic
//! filter cuts what it builds, as the join to the two nations of Q7 keeps 8.01K of its 100K
//! suppliers and 120.5K of its 1.5M customers at SF10. Its scan must wait for that filter, which
//! [`super::heldinput`]'s build sides do (#433). A join above whose own build side keeps every key,
//! as Q8's join of all 25 nations to its suppliers, cuts nothing; the build side is then the 16th or
//! less it reads.
//!
//! Where the probe side has no filter of its own, every row it reads is put to the join's dynamic
//! filter, and a filtered build side guessed at a quarter of it or less is enough
//! ([`filters_unfiltered_probe`]). Q5 joins a year of orders, with their customers, to all 60M
//! `lineitem` rows, guessed at a seventh of them at SF10; partitioned, the `CASE` in the `lineitem`
//! scan cost 2.77 s of row-filter CPU, against 0.77 s collected (#433).
//!
//! An unfiltered build side that holds text is swapped for a filtered probe side of fixed-width
//! columns guessed at no more than twice what it reads, and the join collected
//! ([`narrow_filtered_probe`]). Q10 built on all 1.5M customers, 356.5 MB, to probe a quarter's
//! 573.2K orders; built on the orders, the join's filter cuts the `customer` scan to 427.0K rows at
//! SF10, and Q10 went from 533–544 ms to 479–498 (#433).
//!
//! A `HAVING` is guessed to keep a tenth of its aggregate's input as groups, before its own
//! predicate's share ([`HAVING_GROUPS`]). Q18's `IN (SELECT l_orderkey FROM lineitem GROUP BY
//! l_orderkey HAVING sum(l_quantity) > 300)` keeps 624 of 15M orders at SF10, and was guessed at a
//! third of `lineitem`'s 2.55 GB, so its semi join stayed partitioned. Once
//! [`super::havinggroups`] joins those groups to the orders in its place, that guess built the join
//! on all 15M orders and their customers, and the statement was refused under 2 GiB (#433).
//!
//! Where the footers' statistics give both sides' rows ([`super::cardinality`]), a side estimated
//! at a [`MARGIN`]th of the other's rows or less is built on though the bytes and the guess did not
//! choose it ([`larger_by_rows`]); at a [`COLLECT_BELOW`]th the join is collected too. TPC-H Q8 at
//! SF10 built on 4.56M orders (223 MB) to probe 122.4K `lineitem` rows; the footers' row counts and
//! the `p_type` dictionary's 150 values put the `lineitem` side at 400K. An estimate with a guess in
//! it, or an operator it cannot read, leaves the choice as it was.

use std::sync::Arc;

use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{JoinType, Result};
use datafusion_datasource::source::DataSourceExec;
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr, Literal,
    NotExpr, TryCastExpr,
};
use datafusion_physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::{ExecutionPlan, replace_children_if_necessary};
use datafusion_session::PhysicalOptimizerRule;

use super::sharing::few_rows;
use super::smallinputs::bytes_read;

#[derive(Debug, Default)]
pub struct BuildOnSmaller;

/// The semi join [`super::joinedgroups`] adds, collected on its keys where they read at most a
/// sixteenth of what it filters. Partitioned, the dynamic filter it gives its probe's scan is a
/// `CASE` over the repartition hash of every row: in TPC-H Q17 at SF10, 3.19 s of the scan's CPU
/// over 60M rows, against 0.32 s for the collected filter.
fn collect_keys(j: &HashJoinExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if *j.partition_mode() != PartitionMode::Partitioned
        || *j.join_type() != JoinType::RightSemi
        || j.left().schema().fields().len() != 1
        || j.left().schema().field(0).name() != super::joinedgroups::KEY
    {
        return Ok(None);
    }
    match (bytes_read(j.left()), bytes_read(j.right())) {
        (Some(keys), Some(probe)) if keys.saturating_mul(16) <= probe => Ok(Some(Arc::new(
            j.builder()
                .with_partition_mode(PartitionMode::CollectLeft)
                .build()?,
        ))),
        _ => Ok(None),
    }
}

/// Whether a semi join building on `build` is collected: its build side is guessed to keep at most
/// an eighth of what `probe` reads.
fn filters_probe(build: &Arc<dyn ExecutionPlan>, probe: &Arc<dyn ExecutionPlan>) -> bool {
    matches!(
        (bytes_kept(build), bytes_read(probe)),
        (Some(b), Some(p)) if b.saturating_mul(DECISIVE as u64) <= p
    )
}

/// Whether an inner join building on `build` is collected though the guess did not choose its side:
/// a filter under `build` is guessed to keep part of what it reads, and what it keeps is at most a
/// [`FAR`]th of what `probe` is guessed to keep.
fn filtered_far_smaller(build: &Arc<dyn ExecutionPlan>, probe: &Arc<dyn ExecutionPlan>) -> bool {
    matches!(
        (bytes_kept(build), bytes_read(build), bytes_kept(probe)),
        (Some(kb), Some(rb), Some(kp)) if kb < rb && kb as f64 * FAR <= kp as f64
    )
}

/// Collects each partitioned inner join under `p` whose build side reads at most a [`READS_LESS`]th
/// of what its probe side reads and holds a column that a join above probes on, `above`: that
/// join's dynamic filter reaches the build side's scan, so the table built holds only the rows it
/// keeps, while every row of the probe's scan is put to this join's own filter. Partitioned, that
/// filter is a `CASE` over each row's repartition hash; collected, one hash lookup. TPC-H Q7 joins
/// `lineitem` to all 100K suppliers and its orders to all 1.5M customers, and the joins above, to
/// the two nations of its `OR`, keep 8.01K and 120.5K of them. At SF10 partitioned, the `lineitem`
/// scan's row filter took 1.14 s of CPU and the `orders` scan's 0.86 s, against 0.31 s and 0.12 s
/// collected, one `EXPLAIN ANALYZE` each at a 1-minute load of 4.0 (#433). Where no join above
/// filters the build side, it is built whole on one thread: collecting Q19's join to `part` at a
/// 16th made Q19 a fifth slower at SF10.
///
/// A dynamic filter reaches a scan through projections, filters, repartitions and both sides of an
/// inner hash join; any other operator ends `above`. Columns are told apart by name only, so a
/// name the probe side shares with the build side may collect a join no filter reaches.
fn filtered_from_above(
    p: Arc<dyn ExecutionPlan>,
    above: &[String],
) -> Result<Arc<dyn ExecutionPlan>> {
    let Some(j) = p.downcast_ref::<HashJoinExec>() else {
        let passes = p.is::<ProjectionExec>()
            || p.is::<FilterExec>()
            || p.is::<RepartitionExec>()
            || p.is::<CoalescePartitionsExec>();
        let above = if passes { above } else { &[] };
        let children = p
            .children()
            .into_iter()
            .map(|c| filtered_from_above(Arc::clone(c), above))
            .collect::<Result<Vec<_>>>()?;
        return replace_children_if_necessary(p, children);
    };
    let inner = *j.join_type() == JoinType::Inner;
    let (left_above, mut right_above) = match inner {
        true => (above.to_vec(), above.to_vec()),
        false => (Vec::new(), Vec::new()),
    };
    if inner {
        right_above.extend(
            j.on()
                .iter()
                .filter_map(|(_, r)| r.downcast_ref::<Column>().map(|c| c.name().to_string())),
        );
    }
    let filtered = inner
        && *j.partition_mode() == PartitionMode::Partitioned
        && !j.null_aware
        && reads_far_less(j.left(), j.right())
        && j.left()
            .schema()
            .fields()
            .iter()
            .any(|f| above.iter().any(|a| a == f.name()));
    let left = filtered_from_above(Arc::clone(j.left()), &left_above)?;
    let right = filtered_from_above(Arc::clone(j.right()), &right_above)?;
    if !filtered && Arc::ptr_eq(&left, j.left()) && Arc::ptr_eq(&right, j.right()) {
        return Ok(p);
    }
    let mut b = j.builder().with_new_children(vec![left, right])?;
    if filtered {
        b = b.with_partition_mode(PartitionMode::CollectLeft);
    }
    Ok(Arc::new(b.build()?))
}

/// Whether what `build` reads is at most a [`READS_LESS`]th of what `probe` reads.
fn reads_far_less(build: &Arc<dyn ExecutionPlan>, probe: &Arc<dyn ExecutionPlan>) -> bool {
    matches!(
        (bytes_read(build), bytes_read(probe)),
        (Some(b), Some(p)) if b.saturating_mul(READS_LESS) <= p
    )
}

/// How many times what a build side reads its probe side must read for [`filtered_from_above`] to
/// collect its join.
const READS_LESS: u64 = 16;

/// How many times smaller than its probe side a filtered build side must be guessed to be collected.
const FAR: f64 = 64.0;

/// How many times smaller a side's guessed share must leave it for the guess to decide.
const DECISIVE: f64 = 8.0;

/// Whether an inner join building on `build` is collected though the guess did not choose its
/// side: `probe` has no filter of its own, so the join's dynamic filter is evaluated on every row
/// it reads, and `build` is filtered and guessed to keep at most a [`UNFILTERED`]th of that.
fn filters_unfiltered_probe(
    build: &Arc<dyn ExecutionPlan>,
    probe: &Arc<dyn ExecutionPlan>,
) -> bool {
    matches!(
        (bytes_kept(build), bytes_read(build), bytes_kept(probe), bytes_read(probe)),
        (Some(kb), Some(rb), Some(kp), Some(rp))
            if kb < rb && kp == rp && kb.saturating_mul(UNFILTERED) <= kp
    )
}

/// How many times what a filtered build side is guessed to keep an unfiltered probe side must read
/// for the join to be collected.
const UNFILTERED: u64 = 4;

/// Whether an inner join building on `build` builds on `probe` instead, collected: `build` is one
/// scan, unfiltered, that reads a column not fixed-width, and `probe` is one scan, filtered, that
/// gives only fixed-width columns and is guessed to keep at most [`NARROW`] times what `build`
/// reads. The table then holds narrow rows, and its filter on `build`'s scan, one hash lookup,
/// spares the decoding of the text for the rows it drops. TPC-H Q10 joins all 1.5M customers, with
/// their names, addresses and comments, to a quarter's 573.2K orders, guessed at 1.6 times the
/// customers' bytes. Built on the customers at SF10 the table held 356.5 MB and took 284 ms of CPU
/// to build; built on the orders, 16.7 MB and 12 ms, and the `customer` scan gave 427.0K rows (#433).
fn narrow_filtered_probe(build: &Arc<dyn ExecutionPlan>, probe: &Arc<dyn ExecutionPlan>) -> bool {
    one_scan(build)
        && one_scan(probe)
        && !fixed_width_only(build)
        && fixed_width_only(probe)
        && matches!(
            (bytes_read(build), bytes_kept(build), bytes_kept(probe), bytes_read(probe)),
            (Some(rb), Some(kb), Some(kp), Some(rp))
                if kb == rb && kp < rp && kp <= rb.saturating_mul(NARROW)
        )
}

/// How many times what an unfiltered build side reads a filtered, fixed-width probe side may be
/// guessed to keep for [`narrow_filtered_probe`] to build on it.
const NARROW: u64 = 2;

/// Whether `p` is one scan, read through operators of one input that do not aggregate.
fn one_scan(p: &Arc<dyn ExecutionPlan>) -> bool {
    match p.children().as_slice() {
        [] => p.is::<DataSourceExec>(),
        [c] => {
            !p.is::<AggregateExec>()
                && !p.is::<super::runninggroups::RunningGroupsExec>()
                && one_scan(c)
        }
        _ => false,
    }
}

/// Whether every column `p` gives is a number, a date or time, or a boolean.
fn fixed_width_only(p: &Arc<dyn ExecutionPlan>) -> bool {
    p.schema().fields().iter().all(|f| {
        f.data_type().is_primitive() || f.data_type() == &arrow::datatypes::DataType::Boolean
    })
}

/// Whether `build` is the larger side by the rows the footers' statistics say each side gives, and
/// whether the smaller is [`COLLECT_BELOW`] times smaller, enough to collect the join; `None`
/// unless both estimates are from statistics alone, or when the two are within [`MARGIN`] of each
/// other.
fn larger_by_rows(
    build: &Arc<dyn ExecutionPlan>,
    probe: &Arc<dyn ExecutionPlan>,
) -> Option<(bool, bool)> {
    let (b, p) = (
        super::cardinality::estimate(build)?,
        super::cardinality::estimate(probe)?,
    );
    if !(b.stats && p.stats) {
        return None;
    }
    if p.rows * MARGIN <= b.rows {
        Some((true, p.rows * COLLECT_BELOW <= b.rows))
    } else if b.rows * MARGIN <= p.rows {
        Some((false, b.rows * COLLECT_BELOW <= p.rows))
    } else {
        None
    }
}

/// Whether the footers' row counts, and not the bytes read or the guess, put `j`'s build side where
/// it is: an inner join that [`BuildOnSmaller`] could swap, whose build side the counts say reads at
/// least [`MARGIN`] times fewer rows than its probe side while the bytes or the guess call it the
/// larger. The rule decides that way for such a join, swapping it or keeping its side, so it is
/// derived again here and no marker is kept on the plan.
pub(super) fn built_by_rows(j: &HashJoinExec) -> bool {
    *j.join_type() == JoinType::Inner
        && !j.null_aware
        && matches!(larger_by_rows(j.left(), j.right()), Some((false, _)))
        && builds_larger(j.left(), j.right()).0
}

/// How many times fewer rows than its build side a probe side must be estimated to give, from
/// statistics, for the join to build on the probe side instead.
const MARGIN: f64 = 4.0;

/// How many times fewer rows the new build side must be estimated to give than the new probe side
/// for the swapped join to be collected: its dynamic filter on the probe's scan is then one hash
/// lookup and not the repartition `CASE` of [`filtered_far_smaller`].
const COLLECT_BELOW: f64 = 8.0;

/// Whether `build` is the larger side, and whether a guess said so against the bytes read: by the
/// bytes each reads, unless [`bytes_kept`] guesses one under an eighth of the other. One constant
/// can be five times off, `o_orderstatus = 'F'` keeping half the orders and not a tenth; with the
/// guess deciding at any margin, Q10 built on the 15M `lineitem` rows of `l_returnflag = 'R'`, a
/// quarter of them, rather than on 570K joined orders.
fn builds_larger(build: &Arc<dyn ExecutionPlan>, probe: &Arc<dyn ExecutionPlan>) -> (bool, bool) {
    let (Some(b), Some(p)) = (bytes_read(build), bytes_read(probe)) else {
        return (false, false);
    };
    let by_bytes = b > p;
    let (Some(kb), Some(kp)) = (bytes_kept(build), bytes_kept(probe)) else {
        return (by_bytes, false);
    };
    let (kb, kp) = (kb as f64, kp as f64);
    let larger = if kp >= DECISIVE * kb {
        false
    } else if kb >= DECISIVE * kp {
        true
    } else {
        by_bytes
    };
    (larger, larger != by_bytes)
}

/// The bytes `p` reads, [`bytes_read`], cut by each filter between it and its scans to the share
/// [`kept`] guesses that filter keeps; `None` if a scan cannot be measured.
pub(super) fn bytes_kept(p: &Arc<dyn ExecutionPlan>) -> Option<u64> {
    if let Some(f) = p.downcast_ref::<FilterExec>() {
        let groups = if having_of(f.input()) {
            HAVING_GROUPS
        } else {
            1.0
        };
        return bytes_kept(f.input()).map(|b| (b as f64 * groups * kept(f.predicate())) as u64);
    }
    if let Some(definition) = super::sharing::definition(p) {
        return bytes_kept(&definition);
    }
    let children = p.children();
    if children.is_empty() {
        return bytes_read(p);
    }
    children.into_iter().map(bytes_kept).sum()
}

/// The share of its input a `HAVING`'s aggregate is guessed to keep as groups. Without statistics
/// a grouping's distinct count is a guess too; a tenth is the equality's. Taking every grouped
/// aggregate to keep a tenth was tried and not kept: it changed the plans of Q2 and Q17 too, and
/// those were not measured with it. With only the `HAVING`'s, of TPC-H's 22 plans only Q18's
/// changes, at SF1 and at SF10.
const HAVING_GROUPS: f64 = EQUAL;

/// Whether `p`, the input of a filter, is an aggregate with groups that the filter is the `HAVING`
/// of: its final step, whose rows are the groups.
pub(super) fn having_of(p: &Arc<dyn ExecutionPlan>) -> bool {
    p.downcast_ref::<AggregateExec>()
        .is_some_and(|a| !a.group_expr().is_empty() && !matches!(a.mode(), AggregateMode::Partial))
}

/// The share of rows a predicate is guessed to keep, 0 to 1: the product of its conjuncts', where
/// the range comparisons of one column with constants count as one range and a conjunct it cannot
/// read keeps everything.
pub(super) fn kept(predicate: &Arc<dyn PhysicalExpr>) -> f64 {
    let mut conjuncts = Vec::new();
    split_and(predicate, &mut conjuncts);
    let mut ranged: Vec<&Column> = Vec::new();
    let mut share = 1.0;
    for c in conjuncts {
        if let Some(col) = ranged_column(c) {
            if ranged.contains(&col) {
                continue;
            }
            ranged.push(col);
        }
        share *= kept_one(c).unwrap_or(1.0);
    }
    share
}

pub(super) fn split_and<'a>(
    e: &'a Arc<dyn PhysicalExpr>,
    out: &mut Vec<&'a Arc<dyn PhysicalExpr>>,
) {
    match e.as_ref().downcast_ref::<BinaryExpr>() {
        Some(b) if *b.op() == Operator::And => {
            split_and(b.left(), out);
            split_and(b.right(), out);
        }
        _ => out.push(e),
    }
}

/// The column a range comparison bounds by a constant: `col < 3`, `CAST(col AS t) >= '1994-01-01'`.
fn ranged_column(e: &Arc<dyn PhysicalExpr>) -> Option<&Column> {
    let b = e.as_ref().downcast_ref::<BinaryExpr>()?;
    if !matches!(
        b.op(),
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    ) {
        return None;
    }
    match (column(b.left()), column(b.right())) {
        (Some(c), None) if constant(b.right()) => Some(c),
        (None, Some(c)) if constant(b.left()) => Some(c),
        _ => None,
    }
}

fn column(e: &Arc<dyn PhysicalExpr>) -> Option<&Column> {
    if let Some(c) = e.as_ref().downcast_ref::<CastExpr>() {
        return column(c.expr());
    }
    if let Some(c) = e.as_ref().downcast_ref::<TryCastExpr>() {
        return column(c.expr());
    }
    e.as_ref().downcast_ref::<Column>()
}

fn constant(e: &Arc<dyn PhysicalExpr>) -> bool {
    if let Some(c) = e.as_ref().downcast_ref::<CastExpr>() {
        return constant(c.expr());
    }
    e.as_ref().is::<Literal>()
}

const EQUAL: f64 = 0.1;
const RANGE: f64 = 1.0 / 3.0;

/// The share one conjunct is guessed to keep; everything where it cannot say.
pub(super) fn kept_conjunct(e: &Arc<dyn PhysicalExpr>) -> f64 {
    kept_one(e).unwrap_or(1.0)
}

/// The share one conjunct is guessed to keep, or `None` where it cannot say.
fn kept_one(e: &Arc<dyn PhysicalExpr>) -> Option<f64> {
    if let Some(b) = e.as_ref().downcast_ref::<BinaryExpr>() {
        return match b.op() {
            Operator::And => Some(kept(e)),
            Operator::Or => Some((kept(b.left()) + kept(b.right())).min(1.0)),
            Operator::Eq => Some(EQUAL),
            Operator::NotEq => Some(1.0 - EQUAL),
            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => Some(RANGE),
            _ => None,
        };
    }
    if let Some(l) = e.as_ref().downcast_ref::<LikeExpr>() {
        return Some(if l.negated() { 1.0 - EQUAL } else { EQUAL });
    }
    if let Some(i) = e.as_ref().downcast_ref::<InListExpr>() {
        let any = (EQUAL * i.list().len() as f64).min(1.0);
        return Some(if i.negated() { 1.0 - any } else { any });
    }
    if e.as_ref().is::<IsNullExpr>() {
        return Some(EQUAL);
    }
    if e.as_ref().is::<IsNotNullExpr>() {
        return Some(1.0 - EQUAL);
    }
    // Only a single comparison is negated: the share of `NOT (a AND b)` is not one less a guess
    // that may be too large.
    let n = e.as_ref().downcast_ref::<NotExpr>()?;
    match n.arg().as_ref().downcast_ref::<BinaryExpr>() {
        Some(b) if matches!(b.op(), Operator::And | Operator::Or) => None,
        _ => kept_one(n.arg()).map(|s| 1.0 - s),
    }
}

impl PhysicalOptimizerRule for BuildOnSmaller {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|p| {
            let Some(j) = p.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(p));
            };
            let swappable = j.join_type().supports_swap() && !j.null_aware;
            // The rows a limit kept, or their keys, are the side to build on, whatever was read to
            // find them. A semi join's keys are also collected whole, so the side it filters is read
            // where it is rather than repartitioned. A left join over the kept rows is not: collected
            // over a few thousand rows with repeated keys it ran a hundred times slower (#1951).
            let collect = matches!(j.join_type(), JoinType::RightSemi | JoinType::LeftSemi);
            match (few_rows(j.left()), few_rows(j.right())) {
                (true, _) if !collect => return Ok(Transformed::no(p)),
                (false, true) if swappable && !collect => {
                    return Ok(Transformed::yes(j.swap_inputs(*j.partition_mode())?));
                }
                (true, _) if *j.partition_mode() == PartitionMode::Partitioned => {
                    return Ok(Transformed::yes(Arc::new(
                        j.builder()
                            .with_partition_mode(PartitionMode::CollectLeft)
                            .build()?,
                    )));
                }
                (true, _) => return Ok(Transformed::no(p)),
                (false, true) if swappable => {
                    return Ok(Transformed::yes(j.swap_inputs(PartitionMode::CollectLeft)?));
                }
                _ => {}
            }
            if let Some(collected) = collect_keys(j)? {
                return Ok(Transformed::yes(collected));
            }
            if !swappable {
                return Ok(Transformed::no(p));
            }
            let (swap, guessed) = builds_larger(j.left(), j.right());
            // The rows the footers count decide where they say the other side builds, and that side
            // is collected where it is far smaller. Where they agree with the bytes and the guess,
            // those go on as before.
            let counted = match larger_by_rows(j.left(), j.right()) {
                Some((by_rows, collect)) if by_rows != swap => Some(collect),
                _ => None,
            };
            let swap = if counted.is_some() { !swap } else { swap };
            if !swap
                && *j.join_type() == JoinType::Inner
                && *j.partition_mode() == PartitionMode::Partitioned
                && narrow_filtered_probe(j.left(), j.right())
            {
                return Ok(Transformed::yes(j.swap_inputs(PartitionMode::CollectLeft)?));
            }
            let (build, probe) = if swap {
                (j.right(), j.left())
            } else {
                (j.left(), j.right())
            };
            let mode = match j.partition_mode() {
                PartitionMode::Partitioned
                    if *j.join_type() == JoinType::Inner && counted == Some(true) =>
                {
                    PartitionMode::CollectLeft
                }
                PartitionMode::Partitioned if guessed && *j.join_type() == JoinType::Inner => {
                    PartitionMode::CollectLeft
                }
                PartitionMode::Partitioned
                    if *j.join_type() == JoinType::Inner
                        && filters_unfiltered_probe(build, probe) =>
                {
                    PartitionMode::CollectLeft
                }
                PartitionMode::Partitioned if collect && filters_probe(build, probe) => {
                    PartitionMode::CollectLeft
                }
                PartitionMode::Partitioned
                    if *j.join_type() == JoinType::Inner && filtered_far_smaller(build, probe) =>
                {
                    PartitionMode::CollectLeft
                }
                m => *m,
            };
            if swap {
                Ok(Transformed::yes(j.swap_inputs(mode)?))
            } else if mode != *j.partition_mode() {
                Ok(Transformed::yes(Arc::new(
                    j.builder().with_partition_mode(mode).build()?,
                )))
            } else {
                Ok(Transformed::no(p))
            }
        })
        .and_then(|t| filtered_from_above(t.data, &[]))
    }

    fn name(&self) -> &str {
        "build_on_smaller"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
