//! `StaticRowFilters`: a Parquet scan evaluates its predicate in the reader only when that
//! filter is expected to drop most rows before the other columns are decoded.
//!
//! With `pushdown_filters` the reader evaluates each conjunct in a pass of its own, over the
//! rows the ones before it kept, and decodes the other columns only for the rows all of them
//! keep. On an unclustered column that pass costs more than the decode it saves. TPC-H Q6 is
//! five conjuncts on three columns over unclustered rows: at SF10 its `lineitem` scan took
//! 3.27 s of CPU in the reader, against 1.84 s read whole and filtered above (#433). Turning
//! reader row filters off at SF10 and 8 threads took the 22 queries from about 8,300 ms to
//! 7,900 ms (Q9 1,132 to 849, Q20 440 to 318, and Q8, Q17 and Q4 down with them). Q7 and Q18
//! went the other way, and turning off dynamic-filter pushdown alone slowed Q19 (427 to 640)
//! and Q10 (496 to 587).
//!
//! So a scan keeps its per-conjunct row filter in these cases, and only these (a scan that does not
//! may still read its predicate in one pass, [`single_pass`]):
//!
//! - It holds a top-k's dynamic filter, which is not a join's. The operators above the scan
//!   see only the rows it keeps.
//! - Every dynamic join filter it holds comes from a small build side, and the scan reads a
//!   column the predicate does not (a direct join otherwise drops the same rows immediately
//!   above, and a scan of only the predicate's columns has nothing else to decode). Small is
//!   [`SMALL_DIRECT`] times under what the scan reads when every such filter comes from a join
//!   that probes the scan directly, and [`SMALL_THROUGH`] times when one reaches it through
//!   another join: the joins between would carry the rows. A build side that is a few rows, or
//!   a `HAVING`'s groups, counts as small whatever it read. One large build's filter among them
//!   leaves the whole predicate to the filter above: that pass runs on every row.
//! - It holds a direct join's filter and reads a variable-width column the predicate does not.
//!   The filter spares that column's decode even when the build side is not smaller than the
//!   scan, as TPC-H Q10's customers are not smaller than a quarter of orders.
//! - It holds an equality or a range on the scan's leading sort column. The file's row-group
//!   statistics skip the groups outside that range, and the row filter then skips the other
//!   columns in the groups that overlap it. An equality on a column the scan does not report
//!   as sorted stays above the reader: it keeps a share of every page (`l_returnflag = 'R'`).
//!
//! Every predicate such a scan holds is enforced above it as well. A table's `WHERE` reaches
//! the scan as `Inexact` (`catalog.rs`), so its `FilterExec` stays. What else a scan holds, a
//! join's or a top-k's filter, is that operator's own to enforce. Row groups and pages are
//! still pruned from statistics either way.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{ColumnStatistics, Result};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource_parquet::source::ParquetSource;
use datafusion_expr::Operator;
use datafusion_physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, Literal,
};
use datafusion_physical_expr::utils::{collect_columns, split_conjunction};
use datafusion_physical_expr::{AnalysisContext, PhysicalExpr, analyze, conjunction};
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::aggregates::AggregateExec;
use datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::joins::HashJoinExec;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_session::PhysicalOptimizerRule;

use super::buildside::bytes_kept;
use super::sharing::{few_rows, passes_rows};
use super::smallinputs::bytes_read;

#[derive(Debug, Default)]
pub struct StaticRowFilters;

/// How many times smaller a direct probe's build side must be guessed, against what the scan
/// reads, before its filter is a row filter. An eighth kept a year of orders and
/// `p_name LIKE '%green%'`, whose row filters cost more than the rows they dropped on the fact
/// table they probe directly. 256 keeps a build on the order of TPC-H Q19's parts.
const SMALL_DIRECT: u64 = 256;

/// As [`SMALL_DIRECT`], for a filter that reaches the scan through another join. The joins
/// between carry every row the filter would have dropped: TPC-H Q7's customers of two nations
/// are about an eighth of its orders, and leaving the filter to that join built the one
/// between on all 15M orders.
const SMALL_THROUGH: u64 = 8;

/// The most of a scan's rows a predicate may keep, by its statistics, and still be evaluated in
/// one pass for the other columns' sake ([`single_pass`]).
const SINGLE_PASS_KEEPS: f64 = 0.5;

/// The dynamic filters the plan's hash joins produce: for each, the build side it was made
/// from, and for each scan a join probes directly ([`probed_scan`]), the ids of the filters
/// that join gives it.
struct JoinFilters {
    builds: HashMap<u64, Arc<dyn ExecutionPlan>>,
    direct: HashMap<usize, HashSet<u64>>,
}

/// The address of a plan node, which identifies a scan while the plan is walked.
fn address(p: &Arc<dyn ExecutionPlan>) -> usize {
    Arc::as_ptr(p) as *const () as usize
}

fn join_filters(plan: &Arc<dyn ExecutionPlan>) -> Result<JoinFilters> {
    let mut builds: HashMap<u64, Arc<dyn ExecutionPlan>> = HashMap::new();
    let mut direct: HashMap<usize, HashSet<u64>> = HashMap::new();
    plan.apply(|node| {
        if let Some(j) = node.downcast_ref::<HashJoinExec>() {
            let produced: Vec<u64> = node
                .dynamic_expressions_produced()
                .iter()
                .filter_map(|f| f.expression_id())
                .collect();
            if let Some(scan) = probed_scan(j.right()) {
                direct.entry(address(scan)).or_default().extend(&produced);
            }
            for id in &produced {
                builds.insert(*id, Arc::clone(j.left()));
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(JoinFilters { builds, direct })
}

/// The scan under a join's probe side `p`, where the rows it gives reach the join through filters,
/// projections, repartitions and the catalogue's `CancelExec` alone. A join's filter that reaches a
/// scan through another join or an aggregate does not.
fn probed_scan(p: &Arc<dyn ExecutionPlan>) -> Option<&Arc<dyn ExecutionPlan>> {
    if p.is::<DataSourceExec>() {
        return Some(p);
    }
    if p.is::<FilterExec>()
        || p.is::<super::progressive::ProgressiveFilterExec>()
        || p.is::<ProjectionExec>()
        || p.is::<RepartitionExec>()
        || p.is::<CoalescePartitionsExec>()
        || p.is::<super::cancel::CancelExec>()
    {
        return probed_scan(p.children().into_iter().next()?);
    }
    None
}

/// What dynamic filters `predicate` holds: whether it holds any, whether all it holds are joins',
/// and whether all it holds are from joins that probe the scan directly, whose ids are `direct`.
fn dynamic(
    predicate: &Arc<dyn PhysicalExpr>,
    joins: &HashSet<u64>,
    direct: Option<&HashSet<u64>>,
) -> (bool, bool, bool) {
    let (mut any, mut all_joins, mut all_direct) = (false, true, true);
    predicate
        .apply(|e| {
            if e.is::<DynamicFilterPhysicalExpr>() {
                any = true;
                let id = e.expression_id();
                all_joins &= id.is_some_and(|id| joins.contains(&id));
                all_direct &= id.is_some_and(|id| direct.is_some_and(|d| d.contains(&id)));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("the closure does not fail");
    (any, all_joins, all_direct)
}

fn dynamic_ids(predicate: &Arc<dyn PhysicalExpr>) -> Vec<u64> {
    let mut ids = Vec::new();
    predicate
        .apply(|e| {
            if e.is::<DynamicFilterPhysicalExpr>()
                && let Some(id) = e.expression_id()
            {
                ids.push(id);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("the closure does not fail");
    ids
}

/// `a = 5` or `5 = a`, over a column or an expression of one.
fn equality(conjunct: &Arc<dyn PhysicalExpr>) -> bool {
    conjunct.downcast_ref::<BinaryExpr>().is_some_and(|b| {
        *b.op() == Operator::Eq && (b.left().is::<Literal>() || b.right().is::<Literal>())
    })
}

/// `a < 5` or `5 < a`, and the other three range comparisons, over a column or an expression of one.
fn range_cmp(conjunct: &Arc<dyn PhysicalExpr>) -> bool {
    conjunct.downcast_ref::<BinaryExpr>().is_some_and(|b| {
        matches!(
            *b.op(),
            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        ) && (b.left().is::<Literal>() || b.right().is::<Literal>())
    })
}

/// Whether the reader should evaluate `predicate` for `scan`.
fn prunes_strongly(
    predicate: &Arc<dyn PhysicalExpr>,
    scan: &Arc<dyn ExecutionPlan>,
    at: usize,
    joins: &JoinFilters,
) -> bool {
    let join_ids: HashSet<u64> = joins.builds.keys().copied().collect();
    let (any, all_joins, all_direct) = dynamic(predicate, &join_ids, joins.direct.get(&at));
    if any && !all_joins {
        return true;
    }
    let schema = scan.schema();
    let read: Vec<String> = collect_columns(predicate)
        .into_iter()
        .map(|c| c.name().to_string())
        .collect();
    let unread = || {
        schema
            .fields()
            .iter()
            .filter(|f| !read.iter().any(|r| r == f.name()))
    };
    if any && all_joins {
        let ids = dynamic_ids(predicate);
        let times = if all_direct {
            SMALL_DIRECT
        } else {
            SMALL_THROUGH
        };
        let scan_bytes = bytes_read(scan);
        let all_small = !ids.is_empty()
            && ids.iter().all(|id| {
                joins
                    .builds
                    .get(id)
                    .is_some_and(|build| small_build(build, scan_bytes, joins, times))
            });
        // A direct join drops the same rows immediately above, and a scan of only the
        // predicate's columns has no other column whose decode the filter could spare.
        if all_small && !(all_direct && unread().next().is_none()) {
            return true;
        }
        if all_direct && unread().any(|f| !fixed_width(f.data_type())) {
            return true;
        }
    }
    on_leading_sort(predicate, scan)
}

/// `predicate` with the conjuncts of a small build side's dynamic filter first, the rest in their
/// order, or `predicate` itself when that is its order already. The reader evaluates the conjuncts
/// one after another over the rows the ones before it kept, and the filters reach the scan in the
/// order of the joins above it, not of how many rows each drops. TPC-H Q18's `orders` scan met the
/// customer join's partitioned `CASE` first, on all 15M rows, and the `HAVING`'s 624 groups after
/// it: 880 ms of CPU in the row filter at SF10, most of it over rows the groups drop.
fn small_builds_first(
    predicate: &Arc<dyn PhysicalExpr>,
    joins: &JoinFilters,
) -> Arc<dyn PhysicalExpr> {
    let conjuncts = split_conjunction(predicate);
    let small = |c: &Arc<dyn PhysicalExpr>| {
        let ids = dynamic_ids(c);
        !ids.is_empty()
            && ids.iter().all(|id| {
                joins
                    .builds
                    .get(id)
                    .is_some_and(|b| few_rows(b) || having_groups(b))
            })
    };
    let mut ordered: Vec<Arc<dyn PhysicalExpr>> = conjuncts.iter().map(|c| Arc::clone(c)).collect();
    ordered.sort_by_key(|c| !small(c));
    if ordered
        .iter()
        .zip(&conjuncts)
        .all(|(a, b)| Arc::ptr_eq(a, b))
    {
        return Arc::clone(predicate);
    }
    conjunction(ordered)
}

/// Whether `build` should drop most of a scan that reads `scan_bytes`: a few rows, a `HAVING`'s
/// groups, or at most `1/times` of those bytes.
fn small_build(
    build: &Arc<dyn ExecutionPlan>,
    scan_bytes: Option<u64>,
    joins: &JoinFilters,
    times: u64,
) -> bool {
    if few_rows(build) || having_groups(build) || cut_by_small_join(build, joins, times) {
        return true;
    }
    match (bytes_kept(build), scan_bytes) {
        (Some(b), Some(s)) => b.saturating_mul(times) <= s,
        _ => false,
    }
}

/// Whether `build` reads one scan, under filters and projections alone, that a join's dynamic
/// filter cuts, and that join's own build side is small next to what the scan reads
/// ([`small_build`]). The rows `build` holds are then few though the bytes it reads are not, and
/// `bytes_kept` counts the scan's whole file. TPC-H Q7's customers read 200.0 MB at SF10, over an
/// eighth of the 974.3 MB its `orders` scan reads, but the join of the two nations above cuts
/// them to 120.5K of 1.5M rows.
fn cut_by_small_join(build: &Arc<dyn ExecutionPlan>, joins: &JoinFilters, times: u64) -> bool {
    if let Some(scan) = build.downcast_ref::<DataSourceExec>() {
        let Some(predicate) = scan
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .and_then(|c| c.file_source().downcast_ref::<ParquetSource>())
            .and_then(|s| s.filter())
        else {
            return false;
        };
        let ids = dynamic_ids(&predicate);
        let bytes = bytes_read(build);
        return !ids.is_empty()
            && ids.iter().all(|id| {
                joins
                    .builds
                    .get(id)
                    .is_some_and(|b| small_build(b, bytes, joins, times))
            });
    }
    match build.children().as_slice() {
        [c] if passes_rows(build) => cut_by_small_join(c, joins, times),
        _ => false,
    }
}

/// Whether `p` is a filter over an aggregate's groups, through projections and repartitions.
/// The files it read are not the rows it holds: TPC-H Q18's `HAVING` keeps 624 of 15M orders.
fn having_groups(p: &Arc<dyn ExecutionPlan>) -> bool {
    if let Some(f) = p.downcast_ref::<FilterExec>() {
        return under_aggregate(f.input());
    }
    match p.children().as_slice() {
        [c] if passes(p) => having_groups(c),
        _ => false,
    }
}

fn under_aggregate(p: &Arc<dyn ExecutionPlan>) -> bool {
    // A streamed group-by is still an aggregate's groups. A `HAVING` over it keeps as few of
    // them as one over the hash aggregate, and its filter belongs first in the scan for the
    // same reason.
    p.is::<AggregateExec>()
        || p.is::<super::runninggroups::RunningGroupsExec>()
        || match p.children().as_slice() {
            [c] if passes(p) => under_aggregate(c),
            _ => false,
        }
}

fn passes(p: &Arc<dyn ExecutionPlan>) -> bool {
    p.is::<ProjectionExec>() || p.is::<RepartitionExec>() || p.is::<CoalescePartitionsExec>()
}

/// An equality or a range on `scan`'s leading sort column, the one its row-group statistics
/// cluster. Nothing, when the scan reports no order.
fn on_leading_sort(predicate: &Arc<dyn PhysicalExpr>, scan: &Arc<dyn ExecutionPlan>) -> bool {
    let Some(ordering) = scan.properties().output_ordering() else {
        return false;
    };
    let Some(column) = ordering.first().expr.downcast_ref::<Column>() else {
        return false;
    };
    let column = column.name();
    split_conjunction(predicate).into_iter().any(|c| {
        let cols = collect_columns(c);
        cols.len() == 1
            && cols.iter().any(|col| col.name() == column)
            && (equality(c) || range_cmp(c))
    })
}

/// Whether a scan the reader does not evaluate row by row should still evaluate its predicate in
/// one pass, so the columns the predicate does not read decode only for the rows it keeps.
///
/// That is when the scan reads at least [`SINGLE_PASS_UNREAD`] such columns for each the predicate reads, and the footers' statistics put the share of rows
/// the predicate's static conjuncts keep at [`SINGLE_PASS_KEEPS`] or under. Above that the pass over the predicate's columns and the
/// selection it makes cost more than the decode they spare, as TPC-H Q1's 98% does.
fn single_pass(predicate: &Arc<dyn PhysicalExpr>, scan: &Arc<dyn ExecutionPlan>) -> bool {
    let read: HashSet<String> = collect_columns(predicate)
        .into_iter()
        .map(|c| c.name().to_string())
        .collect();
    if scan
        .schema()
        .fields()
        .iter()
        .all(|f| read.contains(f.name()))
    {
        return false;
    }
    // A dynamic filter says nothing of what it will keep, so the estimate is of the rest. It
    // joins the pass, where the columns it reads decode for every row, as they did read whole.
    let fixed: Vec<Arc<dyn PhysicalExpr>> = split_conjunction(predicate)
        .into_iter()
        .filter(|c| dynamic_ids(c).is_empty())
        .cloned()
        .collect();
    !fixed.is_empty() && keeps(&conjunction(fixed), scan).is_some_and(|k| k <= SINGLE_PASS_KEEPS)
}

/// The share of the scan's rows that `predicate` keeps, by the interval analysis `FilterExec`
/// runs over the scan's column statistics. `None` when either has no row count.
fn keeps(predicate: &Arc<dyn PhysicalExpr>, scan: &Arc<dyn ExecutionPlan>) -> Option<f64> {
    let source = scan.downcast_ref::<DataSourceExec>()?.data_source();
    let stats = source.partition_statistics(None).ok()?;
    // The predicate's columns index the table, the statistics the scan's projection of it.
    let table = Arc::clone(
        source
            .downcast_ref::<FileScanConfig>()?
            .file_source()
            .table_schema()
            .table_schema(),
    );
    let projected = scan.schema();
    let columns: Vec<ColumnStatistics> = table
        .fields()
        .iter()
        .map(|f| {
            projected
                .index_of(f.name())
                .ok()
                .and_then(|i| stats.column_statistics.get(i).cloned())
                .unwrap_or_else(ColumnStatistics::new_unknown)
        })
        .collect();
    let context = AnalysisContext::try_from_statistics(&table, &columns).ok()?;
    analyze(predicate, context, &table).ok()?.selectivity
}

/// A number, a date or time, or a boolean: a column whose rows decode at a fixed width.
fn fixed_width(t: &DataType) -> bool {
    t.is_primitive() || matches!(t, DataType::Boolean | DataType::Null)
}

impl PhysicalOptimizerRule for StaticRowFilters {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let joins = join_filters(&plan)?;
        Ok(plan
            .transform_up(|p| {
                let Some(scan) = p.downcast_ref::<DataSourceExec>() else {
                    return Ok(Transformed::no(p));
                };
                let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                    return Ok(Transformed::no(p));
                };
                let Some(source) = config.file_source().downcast_ref::<ParquetSource>() else {
                    return Ok(Transformed::no(p));
                };
                let Some(predicate) = source.filter() else {
                    return Ok(Transformed::no(p));
                };
                if prunes_strongly(&predicate, &p, address(&p), &joins) {
                    let first = small_builds_first(&predicate, &joins);
                    if Arc::ptr_eq(&first, &predicate) {
                        return Ok(Transformed::no(p));
                    }
                    let config = FileScanConfigBuilder::from(config.clone())
                        .with_source(Arc::new(source.with_predicate(first)))
                        .build();
                    return Ok(Transformed::yes(
                        DataSourceExec::from_data_source(config) as _
                    ));
                }
                let source = if single_pass(&predicate, &p) {
                    source.clone().with_single_pass_filter(true)
                } else {
                    source.clone().with_pushdown_filters(false)
                };
                let config = FileScanConfigBuilder::from(config.clone())
                    .with_source(Arc::new(source))
                    .build();
                Ok(Transformed::yes(
                    DataSourceExec::from_data_source(config) as _
                ))
            })?
            .data)
    }

    fn name(&self) -> &str {
        "static_row_filters"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
