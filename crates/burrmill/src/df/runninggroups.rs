//! `RunningGroups`: a group-by over rows already ordered by the group key, one pass and no hash table.
//!
//! TPC-H `lineitem` is generated in `l_orderkey` order. Q18 groups those 60M rows into 15M orders.
//! The partial aggregate hash-builds that many groups and only then has a quarter of the rows left;
//! the hash repartition and the final aggregate hash them again. DuckDB streams the same scan: the
//! key only moves forward, so the open group is the only one that has to be remembered.
//!
//! A file proves that order in one of two ways. Every row group declares the same leading
//! ascending sort on the column and a null count of zero, and each row group's minimum and
//! maximum follow that order. Min and max leave nulls out, so a null count above zero is not
//! decided from the footer. Without that metadata the column is read once and checked, and a
//! null fails the check. The answer is kept against the file's path, length and modification
//! time, so a later statement does not read it again. Files that are not in that order stay on
//! the hash aggregate.
//!
//! Files are handed to the scan in contiguous ranges of the key, and the scan is told to keep that
//! assignment: work stealing or a byte-range split would put one order's rows on two partitions
//! with no record of it. A key that is the last row of one range and the first of the next is
//! withheld by both partitions and combined from the partial states when every partition has
//! finished. Every other group is complete where it is read, so it is emitted there. The operator
//! holds the open group and one batch, and does not spill; the pool is charged for that, and a
//! budget that cannot spare it refuses the statement. Sums are combined from the same partial state
//! the hash aggregate merges, so the result does not depend on which range a boundary key fell in.

use std::collections::HashMap;
use std::fmt;
use std::fs::File;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::task::{Context, Poll, Waker};

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use arrow::datatypes::{
    DataType, Decimal128Type, Int32Type, Int64Type, SchemaRef, UInt32Type, UInt64Type,
};
use arrow::record_batch::RecordBatch;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err, internal_err};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::ColumnarValue;
use datafusion_expr::{EmitTo, GroupsAccumulator};
use datafusion_physical_expr::EquivalenceProperties;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion_session::PhysicalOptimizerRule;
use futures::Stream;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::statistics::Statistics as ParquetStatistics;

use super::cancel::CancelExec;

/// A single file larger than this is left to the hash aggregate: one thread would read it, where
/// the hash aggregate splits it across the target partitions. Several files are already ranges.
const ONE_FILE_BYTES: u64 = 8 << 20;

/// What one sorted file holds at the two ends of `column`.
#[derive(Clone, Debug)]
struct Ends {
    first: ScalarValue,
    last: ScalarValue,
}

#[derive(Clone, Debug)]
enum Proof {
    Empty,
    Unsorted,
    Sorted(Ends),
}

/// The boundary key a partition shares with its neighbour, if the two ranges meet on it.
#[derive(Clone, Debug)]
struct Withhold {
    lo: Option<ScalarValue>,
    hi: Option<ScalarValue>,
}

/// Partial states for one group, one entry per aggregate, each the state columns `merge_batch` reads.
#[derive(Clone)]
struct Held {
    key: Vec<ScalarValue>,
    states: Vec<Vec<ArrayRef>>,
}

struct Gate {
    n: usize,
    done: AtomicUsize,
    failed: AtomicBool,
    held: Mutex<Vec<Held>>,
    waiters: Mutex<Vec<Waker>>,
}

impl Gate {
    fn new(n: usize) -> Self {
        Self {
            n,
            done: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
            held: Mutex::new(Vec::new()),
            waiters: Mutex::new(Vec::new()),
        }
    }

    fn register(&self, groups: Vec<Held>) {
        if !groups.is_empty() {
            self.held
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend(groups);
        }
        self.done.fetch_add(1, Ordering::SeqCst);
        self.wake();
    }

    /// One partition stopped before it could hand in its boundary groups. The last partition
    /// is waiting on every range, so this counts as that partition's check-in and wakes it
    /// with an error instead of a merge of the groups that did arrive.
    fn fail(&self) {
        self.failed.store(true, Ordering::SeqCst);
        self.done.fetch_add(1, Ordering::SeqCst);
        self.wake();
    }

    fn wake(&self) {
        let waiters = std::mem::take(&mut *self.waiters.lock().unwrap_or_else(|e| e.into_inner()));
        for w in waiters {
            w.wake();
        }
    }

    fn poll(&self, cx: &mut Context<'_>) -> Poll<Result<Vec<Held>>> {
        if let Some(err) = self.stopped() {
            return Poll::Ready(Err(err));
        }
        if self.done.load(Ordering::SeqCst) == self.n {
            return Poll::Ready(self.take_held());
        }
        self.waiters
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(cx.waker().clone());
        if let Some(err) = self.stopped() {
            return Poll::Ready(Err(err));
        }
        if self.done.load(Ordering::SeqCst) == self.n {
            Poll::Ready(self.take_held())
        } else {
            Poll::Pending
        }
    }

    fn stopped(&self) -> Option<DataFusionError> {
        self.failed.load(Ordering::SeqCst).then(|| {
            DataFusionError::Execution(
                "a sorted group-by stopped before every range finished".into(),
            )
        })
    }

    fn take_held(&self) -> Result<Vec<Held>> {
        if let Some(err) = self.stopped() {
            return Err(err);
        }
        Ok(std::mem::take(
            &mut *self.held.lock().unwrap_or_else(|e| e.into_inner()),
        ))
    }
}

/// Checks this partition in with the gate. Dropped unreleased — an error, or the stream being
/// cancelled before it finishes — the gate is failed, so the last partition does not wait out
/// the query.
struct Ticket {
    gate: Option<Arc<Gate>>,
}

impl Ticket {
    fn new(gate: Option<Arc<Gate>>) -> Self {
        Self { gate }
    }

    fn empty() -> Self {
        Self { gate: None }
    }

    fn release(&mut self, groups: Vec<Held>) {
        if let Some(gate) = self.gate.take() {
            gate.register(groups);
        }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.fail();
        }
    }
}

#[derive(Debug)]
pub(super) struct RunningGroups;

impl PhysicalOptimizerRule for RunningGroups {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|p| {
            let Some(agg) = p.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(p));
            };
            if !matches!(
                agg.mode(),
                AggregateMode::Final | AggregateMode::FinalPartitioned
            ) {
                return Ok(Transformed::no(p));
            }
            let Some(partial) = partial_under(agg) else {
                return Ok(Transformed::no(p));
            };
            let Some(built) = build(agg, partial, config.execution.target_partitions)? else {
                return Ok(Transformed::no(p));
            };
            Ok(Transformed::yes(built))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "running_groups"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn partial_under(agg: &AggregateExec) -> Option<&AggregateExec> {
    let mut input = &agg.input;
    if let Some(r) = input.downcast_ref::<RepartitionExec>() {
        input = r.input();
    }
    let partial = input.downcast_ref::<AggregateExec>()?;
    (*partial.mode() == AggregateMode::Partial).then_some(partial)
}

fn usable(agg: &AggregateFunctionExpr) -> bool {
    if agg.is_distinct() || !agg.order_bys().is_empty() || !agg.groups_accumulator_supported() {
        return false;
    }
    !matches!(
        agg.fun().name(),
        "array_agg"
            | "string_agg"
            | "first_value"
            | "last_value"
            | "nth_value"
            | "approx_distinct"
            | "approx_median"
            | "approx_percentile_cont"
            | "approx_percentile_cont_with_weight"
            | "stddev"
            | "stddev_pop"
            | "stddev_samp"
            | "var"
            | "var_pop"
            | "var_samp"
            | "var_population"
            | "var_sample"
            | "variance"
            | "corr"
            | "covar"
            | "covar_pop"
            | "covar_samp"
            | "regr_slope"
            | "regr_intercept"
            | "regr_count"
            | "regr_r2"
            | "regr_avgx"
            | "regr_avgy"
            | "regr_sxx"
            | "regr_syy"
            | "regr_sxy"
            | "grouping"
    )
}

fn build(
    final_agg: &AggregateExec,
    partial: &AggregateExec,
    target_partitions: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let group = partial.group_expr();
    if !group.is_single() {
        return Ok(None);
    }
    let keys = group.input_exprs();
    if keys.len() != 1 {
        return Ok(None);
    }
    let Some(column) = keys[0].downcast_ref::<Column>() else {
        return Ok(None);
    };
    if partial.aggr_expr().iter().any(|a| !usable(a)) {
        return Ok(None);
    }
    let key_name = column.name();
    let Some(source) = scan_column(partial.input(), key_name) else {
        return Ok(None);
    };
    let Some((input, withhold)) = regroup(Arc::clone(partial.input()), &source, target_partitions)?
    else {
        return Ok(None);
    };
    let n = withhold.len();
    let merge = withhold.iter().any(|w| w.lo.is_some() || w.hi.is_some());
    let props = input.properties();
    let schema = final_agg.schema();
    let properties = Arc::new(PlanProperties::new(
        EquivalenceProperties::new(Arc::clone(&schema)),
        Partitioning::UnknownPartitioning(n),
        props.emission_type,
        props.boundedness,
    ));
    Ok(Some(Arc::new(RunningGroupsExec {
        input,
        group_expr: keys,
        aggr_expr: partial.aggr_expr().to_vec(),
        filter_expr: partial.filter_expr().to_vec(),
        schema,
        key_count: 1,
        withhold,
        gate: merge.then(|| Arc::new(Gate::new(n))),
        sealed: false,
        properties,
        metrics: ExecutionPlanMetricsSet::new(),
    })))
}

/// The file column `name` names once projections between `input` and the scan are undone.
fn scan_column(input: &Arc<dyn ExecutionPlan>, name: &str) -> Option<String> {
    if input.downcast_ref::<DataSourceExec>().is_some() {
        return Some(name.to_string());
    }
    if let Some(p) = input.downcast_ref::<ProjectionExec>() {
        let proj = p.expr().iter().find(|e| e.alias == name)?;
        let inner = proj.expr.downcast_ref::<Column>()?.name();
        return scan_column(p.input(), inner);
    }
    if let Some(f) = input.downcast_ref::<FilterExec>() {
        return scan_column(f.input(), name);
    }
    if input.downcast_ref::<CancelExec>().is_some() {
        return scan_column(input.children().into_iter().next()?, name);
    }
    None
}

struct Piece {
    file: datafusion_datasource::PartitionedFile,
    ends: Ends,
}

type Regrouped = (Arc<dyn ExecutionPlan>, Vec<Withhold>);

fn regroup(
    input: Arc<dyn ExecutionPlan>,
    column: &str,
    target_partitions: usize,
) -> Result<Option<Regrouped>> {
    let mut scans = 0usize;
    let mut withhold = Vec::new();
    let walked = input.transform_up(|p| {
        let Some(scan) = p.downcast_ref::<DataSourceExec>() else {
            return Ok(Transformed::no(p));
        };
        scans += 1;
        if scans > 1 {
            return Ok(Transformed::no(p));
        }
        let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
            return Ok(Transformed::no(p));
        };
        let Some((groups, held)) = group_files(config, column, target_partitions) else {
            return Ok(Transformed::no(p));
        };
        let n = groups.len();
        let config = FileScanConfigBuilder::from(config.clone())
            .with_file_groups(groups)
            .with_preserve_order(true)
            // A declared partitioning, even an unknown one, stops the scan splitting a file into
            // byte ranges after the ranges above were fixed.
            .with_output_partitioning(Some(Partitioning::UnknownPartitioning(n)))
            .build();
        withhold = held;
        Ok(Transformed::yes(DataSourceExec::from_data_source(config)))
    })?;
    if scans != 1 || withhold.is_empty() {
        return Ok(None);
    }
    Ok(Some((walked.data, withhold)))
}

fn group_files(
    config: &FileScanConfig,
    column: &str,
    target_partitions: usize,
) -> Option<(Vec<FileGroup>, Vec<Withhold>)> {
    let mut pieces = Vec::new();
    for group in &config.file_groups {
        for file in group.iter() {
            let proof = prove(file, column)?;
            match proof {
                Proof::Empty => {}
                Proof::Unsorted => return None,
                Proof::Sorted(ends) => pieces.push(Piece {
                    file: file.clone(),
                    ends,
                }),
            }
        }
    }
    if pieces.is_empty() {
        return None;
    }
    if pieces.len() == 1 && pieces[0].file.object_meta.size > ONE_FILE_BYTES {
        return None;
    }
    pieces.sort_by(|a, b| {
        cmp_value(&a.ends.first, &b.ends.first)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.file.path().cmp(b.file.path()))
    });
    for pair in pieces.windows(2) {
        match cmp_value(&pair[0].ends.last, &pair[1].ends.first)? {
            std::cmp::Ordering::Greater => return None,
            std::cmp::Ordering::Less | std::cmp::Ordering::Equal => {}
        }
    }
    let n = pieces.len().min(target_partitions.max(1)).max(1);
    let mut groups = Vec::with_capacity(n);
    let mut held = Vec::with_capacity(n);
    for i in 0..n {
        let start = i * pieces.len() / n;
        let end = (i + 1) * pieces.len() / n;
        if start == end {
            continue;
        }
        let lo = (start > 0
            && cmp_value(&pieces[start - 1].ends.last, &pieces[start].ends.first)
                == Some(std::cmp::Ordering::Equal))
        .then(|| pieces[start].ends.first.clone());
        let hi = (end < pieces.len()
            && cmp_value(&pieces[end - 1].ends.last, &pieces[end].ends.first)
                == Some(std::cmp::Ordering::Equal))
        .then(|| pieces[end - 1].ends.last.clone());
        let files = pieces[start..end]
            .iter()
            .map(|p| p.file.clone())
            .collect::<Vec<_>>();
        groups.push(FileGroup::new(files));
        held.push(Withhold { lo, hi });
    }
    if groups.len() != held.len() || groups.is_empty() {
        return None;
    }
    Some((groups, held))
}

fn cmp_value(a: &ScalarValue, b: &ScalarValue) -> Option<std::cmp::Ordering> {
    a.partial_cmp(b)
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    path: String,
    len: u64,
    modified: i64,
    column: String,
}

fn cache_key(file: &datafusion_datasource::PartitionedFile, column: &str) -> CacheKey {
    CacheKey {
        path: file.object_meta.location.to_string(),
        len: file.object_meta.size,
        modified: file.object_meta.last_modified.timestamp_millis(),
        column: column.to_string(),
    }
}

/// Whether every file of `files` is ordered on `column` as a group key needs, by the proof a
/// group-by is given ([`prove`]); one that cannot be read is not.
pub(super) fn all_sorted<'a>(
    files: impl Iterator<Item = &'a datafusion_datasource::PartitionedFile>,
    column: &str,
) -> bool {
    let mut any = false;
    for f in files {
        match prove(f, column) {
            Some(Proof::Empty) => {}
            Some(Proof::Sorted(_)) => any = true,
            _ => return false,
        }
    }
    any
}

fn prove(file: &datafusion_datasource::PartitionedFile, column: &str) -> Option<Proof> {
    let key = cache_key(file, column);
    let cache = PROOFS.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(found) = cache.get(&key) {
        return Some(found.clone());
    }
    drop(cache);
    let proof = read_proof(&key.path, column).unwrap_or(Proof::Unsorted);
    // An unreadable file is not cached: the next statement may be able to open it.
    if matches!(proof, Proof::Unsorted) && !readable(&key.path) {
        return None;
    }
    PROOFS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(key, proof.clone());
    Some(proof)
}

fn readable(path: &str) -> bool {
    File::open(filesystem_path(path)).is_ok()
}

/// Object-store paths are absolute filesystem paths with the leading slash omitted.
fn filesystem_path(location: &str) -> std::path::PathBuf {
    if location.starts_with('/') {
        std::path::PathBuf::from(location)
    } else {
        std::path::PathBuf::from("/").join(location)
    }
}

static PROOFS: LazyLock<Mutex<HashMap<CacheKey, Proof>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn read_proof(path: &str, column: &str) -> Option<Proof> {
    let file = File::open(filesystem_path(path)).ok()?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).ok()?;
    if builder.metadata().file_metadata().num_rows() == 0 {
        return Some(Proof::Empty);
    }
    let schema = Arc::clone(builder.schema());
    let idx = schema.index_of(column).ok()?;
    if let Some(ends) = ends_from_metadata(&builder, idx) {
        return Some(Proof::Sorted(ends));
    }
    // Overlapping row-group ranges mean the column is not ordered. That is decided from the
    // footer, so a group-by on an unordered column does not read the column to find out.
    if row_groups_overlap(&builder, idx) {
        return Some(Proof::Unsorted);
    }
    let mask = ProjectionMask::roots(builder.parquet_schema(), [idx]);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(8192)
        .build()
        .ok()?;
    let mut prev: Option<ScalarValue> = None;
    let mut first: Option<ScalarValue> = None;
    for batch in reader {
        let batch = batch.ok()?;
        let col = batch.column(0);
        if !extend_sorted(col, &mut prev, &mut first) {
            return Some(Proof::Unsorted);
        }
    }
    Some(match (first, prev) {
        (Some(first), Some(last)) => Proof::Sorted(Ends { first, last }),
        _ => Proof::Empty,
    })
}

/// Every row group names this column as its leading ascending sort, reports no nulls in it, and
/// the row-group minima and maxima follow. That is the writer's promise that each row group is
/// sorted, plus the check that the row groups themselves are in that order, so the file is not
/// read. Min and max exclude nulls, so a positive null count — or a row group that does not
/// declare the same sort — is not decided here. The column is then read, and a null there is
/// unsorted.
fn ends_from_metadata(builder: &ParquetRecordBatchReaderBuilder<File>, idx: usize) -> Option<Ends> {
    let groups = builder.metadata().row_groups();
    if groups.is_empty() {
        return None;
    }
    let mut nulls_first = None;
    let mut first = None;
    let mut last = None;
    let mut prev_max: Option<ScalarValue> = None;
    for group in groups {
        let sorting = group.sorting_columns()?;
        let leading = sorting.first()?;
        if leading.column_idx as usize != idx || leading.descending {
            return None;
        }
        match nulls_first {
            None => nulls_first = Some(leading.nulls_first),
            Some(same) if same != leading.nulls_first => return None,
            Some(_) => {}
        }
        if idx >= group.num_columns() {
            return None;
        }
        let stats = group.column(idx).statistics()?;
        if stats.null_count_opt() != Some(0) {
            return None;
        }
        let (min, max) = stat_ends(stats)?;
        if let Some(prev) = &prev_max
            && cmp_value(prev, &min)? == std::cmp::Ordering::Greater
        {
            return None;
        }
        if first.is_none() {
            first = Some(min);
        }
        prev_max = Some(max.clone());
        last = Some(max);
    }
    Some(Ends {
        first: first?,
        last: last?,
    })
}

/// `true` when a later row group's minimum is below an earlier one's maximum, which a sorted
/// column cannot do. Missing statistics are not overlap: the values still have to be read.
fn row_groups_overlap(builder: &ParquetRecordBatchReaderBuilder<File>, idx: usize) -> bool {
    let mut prev_max = None;
    for group in builder.metadata().row_groups() {
        if idx >= group.num_columns() {
            return false;
        }
        let Some(stats) = group.column(idx).statistics() else {
            return false;
        };
        let Some((min, max)) = stat_ends(stats) else {
            return false;
        };
        if let Some(prev) = &prev_max
            && cmp_value(prev, &min) == Some(std::cmp::Ordering::Greater)
        {
            return true;
        }
        prev_max = Some(max);
    }
    false
}

fn stat_ends(stats: &ParquetStatistics) -> Option<(ScalarValue, ScalarValue)> {
    match stats {
        ParquetStatistics::Int32(s) if s.min_is_exact() && s.max_is_exact() => Some((
            ScalarValue::Int32(Some(*s.min_opt()?)),
            ScalarValue::Int32(Some(*s.max_opt()?)),
        )),
        ParquetStatistics::Int64(s) if s.min_is_exact() && s.max_is_exact() => Some((
            ScalarValue::Int64(Some(*s.min_opt()?)),
            ScalarValue::Int64(Some(*s.max_opt()?)),
        )),
        _ => None,
    }
}

fn extend_sorted(
    col: &ArrayRef,
    prev: &mut Option<ScalarValue>,
    first: &mut Option<ScalarValue>,
) -> bool {
    let n = col.len();
    if n == 0 {
        return true;
    }
    if col.null_count() > 0 {
        return false;
    }
    match col.data_type() {
        DataType::Int64 => {
            let v = col.as_primitive::<Int64Type>().values();
            if !bump_i64(v, prev, first) {
                return false;
            }
        }
        DataType::Int32 => {
            let v = col.as_primitive::<Int32Type>().values();
            if let Some(p) = prev_i64(prev)
                && v[0] < p
            {
                return false;
            }
            if v.windows(2).any(|w| w[1] < w[0]) {
                return false;
            }
            if first.is_none() {
                *first = Some(ScalarValue::Int32(Some(v[0])));
            }
            *prev = Some(ScalarValue::Int32(Some(*v.last().unwrap())));
        }
        DataType::UInt64 => {
            let v = col.as_primitive::<UInt64Type>().values();
            if let Some(ScalarValue::UInt64(Some(p))) = prev
                && v[0] < *p
            {
                return false;
            }
            if v.windows(2).any(|w| w[1] < w[0]) {
                return false;
            }
            if first.is_none() {
                *first = Some(ScalarValue::UInt64(Some(v[0])));
            }
            *prev = Some(ScalarValue::UInt64(Some(*v.last().unwrap())));
        }
        DataType::Decimal128(_, _) => {
            let v = col.as_primitive::<Decimal128Type>().values();
            if let Some(ScalarValue::Decimal128(Some(p), _, _)) = prev
                && v[0] < *p
            {
                return false;
            }
            if v.windows(2).any(|w| w[1] < w[0]) {
                return false;
            }
            let DataType::Decimal128(p, s) = col.data_type() else {
                return false;
            };
            if first.is_none() {
                *first = Some(ScalarValue::Decimal128(Some(v[0]), *p, *s));
            }
            *prev = Some(ScalarValue::Decimal128(Some(*v.last().unwrap()), *p, *s));
        }
        _ => {
            for i in 0..n {
                let Ok(v) = ScalarValue::try_from_array(col, i) else {
                    return false;
                };
                if v.is_null() {
                    return false;
                }
                if let Some(p) = prev
                    && cmp_value(p, &v) == Some(std::cmp::Ordering::Greater)
                {
                    return false;
                }
                if first.is_none() {
                    *first = Some(v.clone());
                }
                *prev = Some(v);
            }
        }
    }
    true
}

fn prev_i64(prev: &Option<ScalarValue>) -> Option<i32> {
    match prev {
        Some(ScalarValue::Int32(Some(v))) => Some(*v),
        _ => None,
    }
}

fn bump_i64(v: &[i64], prev: &mut Option<ScalarValue>, first: &mut Option<ScalarValue>) -> bool {
    if let Some(ScalarValue::Int64(Some(p))) = prev
        && v[0] < *p
    {
        return false;
    }
    if v.windows(2).any(|w| w[1] < w[0]) {
        return false;
    }
    if first.is_none() {
        *first = Some(ScalarValue::Int64(Some(v[0])));
    }
    *prev = Some(ScalarValue::Int64(Some(*v.last().unwrap())));
    true
}

pub(super) struct RunningGroupsExec {
    input: Arc<dyn ExecutionPlan>,
    group_expr: Vec<Arc<dyn PhysicalExpr>>,
    aggr_expr: Vec<Arc<AggregateFunctionExpr>>,
    filter_expr: Vec<Option<Arc<dyn PhysicalExpr>>>,
    schema: SchemaRef,
    key_count: usize,
    withhold: Vec<Withhold>,
    gate: Option<Arc<Gate>>,
    /// Shows no child, so a pass that re-partitions inputs leaves this one's alone. See [`seal`].
    sealed: bool,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

/// Seals, or unseals, every `RunningGroupsExec` in `plan`. Its input partitions are its key
/// ranges, one for each file group, and there can be fewer of those than the plan's target.
/// `benefits_from_input_partitioning` only speaks for the direct child: a filter or a computed
/// column below it would still be given a round-robin, which mixes the ranges. So the
/// distribution pass runs with the input out of its sight.
pub(super) fn seal(plan: Arc<dyn ExecutionPlan>, sealed: bool) -> Result<Arc<dyn ExecutionPlan>> {
    // Bottom up, so a sealed node under another is reached while the outer one still shows it.
    // Unsealing goes top down, for the same reason.
    let one = |p: Arc<dyn ExecutionPlan>| {
        let Some(running) = p.downcast_ref::<RunningGroupsExec>() else {
            return Ok(Transformed::no(p));
        };
        let mut next = running.clone_parts(Arc::clone(&running.input));
        next.sealed = sealed;
        Ok(Transformed::yes(Arc::new(next) as Arc<dyn ExecutionPlan>))
    };
    if sealed {
        plan.transform_up(one).data()
    } else {
        plan.transform_down(one).data()
    }
}

impl fmt::Debug for RunningGroupsExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunningGroupsExec")
            .field("schema", &self.schema)
            .finish()
    }
}

impl DisplayAs for RunningGroupsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "RunningGroupsExec: groupBy=[")?;
        for (i, e) in self.group_expr.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{e}")?;
        }
        write!(f, "], aggr=[")?;
        for (i, e) in self.aggr_expr.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{}", e.name())?;
        }
        write!(f, "]")
    }
}

impl ExecutionPlan for RunningGroupsExec {
    fn name(&self) -> &'static str {
        "RunningGroupsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        if self.sealed {
            return Vec::new();
        }
        vec![&self.input]
    }

    /// The partitions are the key ranges. A round-robin under this node would mix a key into
    /// several of them, and the running total would no longer be the group's own.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false; self.children().len()]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> Result<datafusion_common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion_common::tree_node::TreeNodeRecursion> {
        let aggregates = self.aggr_expr.iter().flat_map(|aggr| aggr.expressions());
        let filters = self.filter_expr.iter().flatten().cloned();
        datafusion_physical_plan::apply_expression_roots(
            self.group_expr
                .iter()
                .cloned()
                .chain(aggregates)
                .chain(filters),
            f,
        )
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if self.sealed && children.is_empty() {
            return Ok(self);
        }
        let input = children.pop().ok_or_else(|| {
            DataFusionError::Internal("RunningGroupsExec expected one child".into())
        })?;
        if input.properties().partitioning.partition_count() != self.withhold.len() {
            return internal_err!("RunningGroupsExec input partitions changed");
        }
        let mut next = self.as_ref().clone_parts(input);
        next.metrics = ExecutionPlanMetricsSet::new();
        Ok(Arc::new(next))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition >= self.withhold.len() {
            return exec_err!("RunningGroupsExec partition {partition} is out of range");
        }
        // Armed before the child is started. An error here, or the stream being dropped before
        // it checks in, fails the gate so the last partition is not left waiting.
        let ticket = Ticket::new(self.gate.clone());
        let input = self.input.execute(partition, Arc::clone(&context))?;
        let accs = self
            .aggr_expr
            .iter()
            .map(|a| a.create_groups_accumulator())
            .collect::<Result<Vec<_>>>()?;
        let reservation = MemoryConsumer::new(format!("RunningGroupsExec[{partition}]"))
            .register(context.memory_pool());
        reservation
            .try_grow(64 * 1024)
            .map_err(|e| e.context("a sorted group-by's open group"))?;
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let merges = self.gate.is_some() && partition + 1 == self.withhold.len();
        let stream = RunningStream {
            input,
            group_expr: self.group_expr.clone(),
            aggr_expr: self.aggr_expr.clone(),
            filter_expr: self.filter_expr.clone(),
            schema: Arc::clone(&self.schema),
            key_count: self.key_count,
            withhold: self.withhold[partition].clone(),
            saw_group: false,
            accs,
            keys: self
                .schema
                .fields()
                .iter()
                .take(self.key_count)
                .map(|f| arrow::array::new_empty_array(f.data_type()))
                .collect(),
            held: Vec::new(),
            batch_size: context.session_config().batch_size().max(1),
            pending: std::collections::VecDeque::new(),
            reservation,
            baseline,
            kernel_batches: MetricBuilder::new(&self.metrics).counter("kernel_batches", partition),
            row_batches: MetricBuilder::new(&self.metrics).counter("row_batches", partition),
            gate: self.gate.clone(),
            ticket,
            merges,
            phase: Phase::Read,
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

impl RunningGroupsExec {
    fn clone_parts(&self, input: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            input,
            group_expr: self.group_expr.clone(),
            aggr_expr: self.aggr_expr.clone(),
            filter_expr: self.filter_expr.clone(),
            schema: Arc::clone(&self.schema),
            key_count: self.key_count,
            withhold: self.withhold.clone(),
            gate: self.gate.clone(),
            sealed: self.sealed,
            properties: Arc::clone(&self.properties),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

enum Phase {
    Read,
    Wait,
    Done,
}

struct RunningStream {
    input: SendableRecordBatchStream,
    group_expr: Vec<Arc<dyn PhysicalExpr>>,
    aggr_expr: Vec<Arc<AggregateFunctionExpr>>,
    filter_expr: Vec<Option<Arc<dyn PhysicalExpr>>>,
    schema: SchemaRef,
    key_count: usize,
    withhold: Withhold,
    saw_group: bool,
    accs: Vec<Box<dyn GroupsAccumulator>>,
    /// The open groups' keys, one array per key column; the first `ngroups` rows are live.
    keys: Vec<ArrayRef>,
    held: Vec<Held>,
    batch_size: usize,
    pending: std::collections::VecDeque<RecordBatch>,
    reservation: MemoryReservation,
    baseline: BaselineMetrics,
    /// Batches whose group boundaries the comparison kernels found, and those compared row by row.
    kernel_batches: Count,
    row_batches: Count,
    gate: Option<Arc<Gate>>,
    ticket: Ticket,
    /// This partition combines the boundary groups once every range has checked in.
    merges: bool,
    phase: Phase,
}

impl RunningStream {
    fn ngroups(&self) -> usize {
        self.keys.first().map_or(0, |c| c.len())
    }

    fn key_at(&self, index: usize) -> Vec<ScalarValue> {
        self.keys
            .iter()
            .map(|c| ScalarValue::try_from_array(c, index).expect("a key column's value"))
            .collect()
    }

    fn charge(&self) -> Result<()> {
        let mut n = 64 * 1024;
        for acc in &self.accs {
            n += acc.size();
        }
        self.reservation
            .try_resize(n)
            .map_err(|e| e.context("a sorted group-by's open group"))
    }

    fn take_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.pending.is_empty() {
            return Ok(None);
        }
        let batch = self.pending.pop_front().unwrap();
        if batch.num_rows() <= self.batch_size {
            self.baseline.record_output(batch.num_rows());
            return Ok(Some(batch));
        }
        let rest = batch.slice(self.batch_size, batch.num_rows() - self.batch_size);
        let head = batch.slice(0, self.batch_size);
        self.pending.push_front(rest);
        self.baseline.record_output(head.num_rows());
        Ok(Some(head))
    }

    fn consume(&mut self, batch: RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut cols = Vec::with_capacity(self.group_expr.len() + self.aggr_expr.len());
        for expr in &self.group_expr {
            cols.push(column(&expr.evaluate(&batch)?, batch.num_rows())?);
        }
        let mut args = Vec::with_capacity(self.aggr_expr.len());
        for expr in &self.aggr_expr {
            let mut one = Vec::new();
            for e in expr.expressions() {
                one.push(column(&e.evaluate(&batch)?, batch.num_rows())?);
            }
            args.push(one);
        }
        let mut filters = Vec::with_capacity(self.filter_expr.len());
        for expr in &self.filter_expr {
            filters.push(match expr {
                None => None,
                Some(e) => Some(boolean(&e.evaluate(&batch)?, batch.num_rows())?),
            });
        }
        let already = self.ngroups();
        let (ids, added, by_row) = group_ids(&cols, already, &self.keys)?;
        if by_row {
            self.row_batches.add(1);
        } else {
            self.kernel_batches.add(1);
        }
        let total = already + added[0].len();
        debug_assert_eq!(ids.len(), batch.num_rows());
        for (acc, (arg, filter)) in self.accs.iter_mut().zip(args.iter().zip(&filters)) {
            acc.update_batch(arg, &ids, filter.as_ref(), total)?;
        }
        for (col, more) in self.keys.iter_mut().zip(added) {
            if col.is_empty() {
                *col = more;
            } else {
                *col = arrow::compute::concat(&[col.as_ref(), more.as_ref()])?;
            }
        }
        self.drain(true)?;
        self.charge()?;
        Ok(())
    }

    fn drain(&mut self, leave_open: bool) -> Result<()> {
        loop {
            let n = self.ngroups();
            if n == 0 || (leave_open && n == 1) {
                break;
            }
            let key = self.key_at(0);
            // The first group is the low end of this range; the last, once the input is finished,
            // is the high end. Either may be shared with the neighbouring range.
            if self.hold_lo(&key) || (!leave_open && n == 1 && self.hold_hi(&key)) {
                self.capture()?;
                continue;
            }
            let mut end = n - usize::from(leave_open);
            if !leave_open && end > 0 && self.hold_hi(&self.key_at(end - 1)) {
                end -= 1;
            }
            if end == 0 {
                self.capture()?;
                continue;
            }
            self.emit(end)?;
        }
        Ok(())
    }

    /// The open group is the first of this partition and it is the key shared with the previous one.
    fn hold_lo(&self, key: &[ScalarValue]) -> bool {
        !self.saw_group && self.withhold.lo.as_ref() == key.first()
    }

    /// `key` is the high end shared with the next partition. A key that is both ends was kept by
    /// [`Self::hold_lo`].
    fn hold_hi(&self, key: &[ScalarValue]) -> bool {
        self.withhold.hi.as_ref() == key.first() && self.withhold.lo.as_ref() != key.first()
    }

    fn capture(&mut self) -> Result<()> {
        self.saw_group = true;
        let mut states = Vec::with_capacity(self.accs.len());
        for acc in &mut self.accs {
            states.push(acc.state(EmitTo::First(1))?);
        }
        let key = self.key_at(0);
        for col in &mut self.keys {
            *col = col.slice(1, col.len() - 1);
        }
        self.held.push(Held { key, states });
        Ok(())
    }

    fn emit(&mut self, k: usize) -> Result<()> {
        self.saw_group = true;
        let mut columns = Vec::with_capacity(self.key_count + self.accs.len());
        for col in &mut self.keys {
            columns.push(col.slice(0, k));
            *col = col.slice(k, col.len() - k);
        }
        for acc in &mut self.accs {
            columns.push(acc.evaluate(EmitTo::First(k))?);
        }
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), columns)?;
        self.pending.push_back(batch);
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        self.drain(false)?;
        self.charge()?;
        self.ticket.release(std::mem::take(&mut self.held));
        self.phase = if self.merges {
            Phase::Wait
        } else {
            Phase::Done
        };
        Ok(())
    }

    /// The partition stopped before [`Ticket::release`]. Dropping the ticket fails the gate now,
    /// rather than when the scheduler eventually drops this stream.
    fn abandon(&mut self) {
        drop(std::mem::replace(&mut self.ticket, Ticket::empty()));
    }

    fn merge_held(&mut self, held: Vec<Held>) -> Result<()> {
        self.merge_keys(held)
    }
}

pub(super) fn column(value: &ColumnarValue, rows: usize) -> Result<ArrayRef> {
    match value {
        ColumnarValue::Array(a) => Ok(Arc::clone(a)),
        ColumnarValue::Scalar(s) => s.to_array_of_size(rows),
    }
}

fn boolean(value: &ColumnarValue, rows: usize) -> Result<BooleanArray> {
    let array = column(value, rows)?;
    array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .cloned()
        .ok_or_else(|| DataFusionError::Internal("an aggregate filter was not boolean".into()))
}

/// Group ids for `cols`, continuing `keys` when the first row repeats the open group, and the
/// keys of the groups the batch opens, one array per column.
fn group_ids(
    cols: &[ArrayRef],
    already: usize,
    keys: &[ArrayRef],
) -> Result<(Vec<usize>, Vec<ArrayRef>, bool)> {
    let n = cols.first().map(|c| c.len()).unwrap_or(0);
    if n == 0 {
        return Ok((Vec::new(), cols.to_vec(), false));
    }
    let continues = already > 0 && row_matches(cols, 0, keys, already - 1)?;
    // The rows after the first that start a group.
    let (starts, by_row) = group_starts(cols, n)?;
    let mut ids = Vec::with_capacity(n);
    let mut id = if continues { already - 1 } else { already };
    let mut at = 0;
    let mut opens: Vec<u32> = Vec::with_capacity(starts.len() + 1);
    if !continues {
        opens.push(0);
    }
    for start in starts {
        ids.resize(ids.len() + (start as usize - at), id);
        at = start as usize;
        id += 1;
        opens.push(start);
    }
    ids.resize(n, id);
    let opens = arrow::array::UInt32Array::from(opens);
    let added = cols
        .iter()
        .map(|c| arrow::compute::take(c.as_ref(), &opens, None).map_err(DataFusionError::from))
        .collect::<Result<Vec<_>>>()?;
    Ok((ids, added, by_row))
}

/// The rows after the first whose key differs from the row before, in order.
/// Whether any column had to be compared row by row comes second.
fn group_starts(cols: &[ArrayRef], n: usize) -> Result<(Vec<u32>, bool)> {
    let mut by_row = false;
    let mut changed: Option<BooleanArray> = None;
    for col in cols {
        let later = col.slice(1, n - 1);
        let earlier = col.slice(0, n - 1);
        let differs = match arrow::compute::kernels::cmp::distinct(&later, &earlier) {
            Ok(d) => d,
            // A type the comparison kernels do not take: compare row by row.
            Err(_) => {
                by_row = true;
                let mut out = Vec::with_capacity(n - 1);
                for i in 1..n {
                    out.push(!idx_eq(col, i, i - 1)?);
                }
                BooleanArray::from(out)
            }
        };
        changed = Some(match changed {
            None => differs,
            Some(c) => arrow::compute::or(&c, &differs)?,
        });
    }
    let starts = changed
        .map(|c| c.values().set_indices().map(|i| i as u32 + 1).collect())
        .unwrap_or_default();
    Ok((starts, by_row))
}

fn row_matches(cols: &[ArrayRef], row: usize, keys: &[ArrayRef], index: usize) -> Result<bool> {
    for (col, key) in cols.iter().zip(keys) {
        let v = ScalarValue::try_from_array(col, row)?;
        if v != ScalarValue::try_from_array(key, index)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn idx_eq(col: &ArrayRef, a: usize, b: usize) -> Result<bool> {
    if col.is_null(a) || col.is_null(b) {
        return Ok(col.is_null(a) && col.is_null(b));
    }
    let same = match col.data_type() {
        DataType::Int64 => {
            let v = col.as_primitive::<Int64Type>().values();
            v[a] == v[b]
        }
        DataType::Int32 => {
            let v = col.as_primitive::<Int32Type>().values();
            v[a] == v[b]
        }
        DataType::UInt64 => {
            let v = col.as_primitive::<UInt64Type>().values();
            v[a] == v[b]
        }
        DataType::UInt32 => {
            let v = col.as_primitive::<UInt32Type>().values();
            v[a] == v[b]
        }
        DataType::Decimal128(_, _) => {
            let v = col.as_primitive::<Decimal128Type>().values();
            v[a] == v[b]
        }
        _ => {
            let left = ScalarValue::try_from_array(col, a)?;
            let right = ScalarValue::try_from_array(col, b)?;
            left == right
        }
    };
    Ok(same)
}

impl Stream for RunningStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let timer = this.baseline.elapsed_compute().clone();
        let _timer = timer.timer();
        loop {
            if let Some(batch) = this.take_batch().transpose() {
                return Poll::Ready(Some(batch));
            }
            match this.phase {
                Phase::Done => {
                    this.reservation.free();
                    return Poll::Ready(None);
                }
                Phase::Wait => {
                    let Some(gate) = &this.gate else {
                        this.phase = Phase::Done;
                        continue;
                    };
                    match gate.poll(cx) {
                        Poll::Ready(Ok(held)) => match this.merge_held(held) {
                            Ok(()) => continue,
                            Err(e) => return Poll::Ready(Some(Err(e))),
                        },
                        Poll::Ready(Err(e)) => {
                            this.phase = Phase::Done;
                            return Poll::Ready(Some(Err(e)));
                        }
                        Poll::Pending => return Poll::Pending,
                    }
                }
                Phase::Read => match this.input.as_mut().poll_next(cx) {
                    Poll::Ready(Some(Ok(batch))) => {
                        if let Err(e) = this.consume(batch) {
                            this.abandon();
                            return Poll::Ready(Some(Err(e)));
                        }
                    }
                    Poll::Ready(Some(Err(e))) => {
                        this.abandon();
                        return Poll::Ready(Some(Err(e)));
                    }
                    Poll::Ready(None) => {
                        if let Err(e) = this.finish() {
                            this.abandon();
                            return Poll::Ready(Some(Err(e)));
                        }
                    }
                    Poll::Pending => return Poll::Pending,
                },
            }
        }
    }
}

// merge_held is completed below by replacing the stub. The function is defined on the impl.
impl RunningStream {
    fn merge_keys(&mut self, held: Vec<Held>) -> Result<()> {
        if held.is_empty() {
            self.phase = Phase::Done;
            return Ok(());
        }
        let mut buckets: Vec<(Vec<ScalarValue>, Vec<Held>)> = Vec::new();
        for group in held {
            if let Some((_, bucket)) = buckets.iter_mut().find(|(k, _)| k == &group.key) {
                bucket.push(group);
            } else {
                buckets.push((group.key.clone(), vec![group]));
            }
        }
        buckets.sort_by(|(a, _), (b, _)| {
            a.iter()
                .zip(b)
                .find_map(|(x, y)| {
                    let c = cmp_value(x, y)?;
                    (c != std::cmp::Ordering::Equal).then_some(c)
                })
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        let mut key_cols: Vec<Vec<ScalarValue>> = vec![Vec::new(); self.key_count];
        let mut columns: Vec<Vec<ArrayRef>> = vec![Vec::new(); self.aggr_expr.len()];
        for (key, groups) in &buckets {
            let mut accs = self
                .aggr_expr
                .iter()
                .map(|a| a.create_groups_accumulator())
                .collect::<Result<Vec<_>>>()?;
            for group in groups {
                for (acc, state) in accs.iter_mut().zip(&group.states) {
                    acc.merge_batch(state, &[0], 1)?;
                }
            }
            for (i, part) in key.iter().enumerate() {
                key_cols[i].push(part.clone());
            }
            for (i, acc) in accs.iter_mut().enumerate() {
                columns[i].push(acc.evaluate(EmitTo::All)?);
            }
        }
        let mut out = Vec::with_capacity(self.key_count + columns.len());
        for col in key_cols {
            out.push(ScalarValue::iter_to_array(col)?);
        }
        for parts in columns {
            out.push(arrow::compute::concat(
                &parts.iter().map(|a| a.as_ref()).collect::<Vec<_>>(),
            )?);
        }
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), out)?;
        self.pending.push_back(batch);
        self.phase = Phase::Done;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::task::Wake;
    use std::thread::Thread;
    use std::time::{Duration, Instant};

    use super::*;

    struct Park(Thread);

    impl Wake for Park {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    /// Poll until the gate opens or two seconds pass. A partition that never checks in used to
    /// leave this wait pending for the rest of the query.
    fn wait_for(gate: &Gate) -> Result<Vec<Held>> {
        let waker = Waker::from(Arc::new(Park(std::thread::current())));
        let mut cx = Context::from_waker(&waker);
        let start = Instant::now();
        loop {
            match gate.poll(&mut cx) {
                Poll::Ready(result) => return result,
                Poll::Pending if start.elapsed() > Duration::from_secs(2) => {
                    panic!("the last partition was still waiting on the gate");
                }
                Poll::Pending => std::thread::park_timeout(Duration::from_millis(50)),
            }
        }
    }

    #[test]
    fn an_error_before_register_releases_the_gate() {
        let gate = Arc::new(Gate::new(2));
        let waiting = Arc::clone(&gate);
        let handle = std::thread::spawn(move || wait_for(&waiting));
        // The other partition errors, or is cancelled, before `Ticket::release`.
        drop(Ticket::new(Some(gate)));
        match handle.join().unwrap() {
            Err(err) => {
                let err = err.to_string();
                assert!(err.contains("stopped before every range finished"), "{err}");
            }
            Ok(_) => panic!("the gate merged after a partition failed"),
        }
    }

    #[test]
    fn every_partition_checking_in_opens_the_gate() {
        let gate = Arc::new(Gate::new(2));
        gate.register(Vec::new());
        let waiting = Arc::clone(&gate);
        let handle = std::thread::spawn(move || wait_for(&waiting));
        gate.register(Vec::new());
        assert!(handle.join().unwrap().unwrap().is_empty());
    }
}
