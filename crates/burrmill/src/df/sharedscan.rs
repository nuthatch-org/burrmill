//! `SharedScans`: two reads of the same Parquet columns under the same filter decode them once.
//!
//! TPC-H Q21 reads `lineitem` three times. Two of the reads take the same four columns under the
//! same `l_receiptdate > l_commitdate`; the first also holds the joins' dynamic filters, which the
//! reader applies as it decodes, so it keeps 734.5 K of 60 M rows after decoding all four columns
//! twice over (once for the filter, once for the output); the other keeps 37.9 M. The second read's
//! decode is the first's again.
//!
//! A `FilterExec` over a Parquet scan that another `FilterExec` over a scan matches (same files,
//! same columns, same static filter, same filtered output) becomes a [`SharedScanExec`]. The first
//! of the group to be polled for a partition, its driver, decodes that partition without the
//! dynamic filters, keeps each batch in a buffer charged to the memory pool, and passes it on with
//! its own dynamic filter applied to the rows. A reader that comes after the driver has finished
//! takes the buffer instead of reading the files.
//!
//! The buffer is a saving and never a need. A group keeps at most three eighths of the pool, and
//! keeps nothing once the pool as a whole is half full; a driver that cannot keep a batch drops what it has
//! kept, and the readers read the files themselves, as they did before the rule. So do a reader
//! that comes while a driver is still running or after the buffer is spent, and one that comes
//! after a driver stopped early. Each node keeps its original subtree for that. A dynamic filter
//! only ever removes rows the join above would remove, so leaving it off, or off the scan that did
//! not apply it as it decoded, changes no answer.
//!
//! What a group keeps is not given back when another operator asks the pool for more: those limits
//! are all that stand between the buffer and an operator that later needs the rest of the pool, and
//! a statement whose other operators need more than the pool less a group's buffer is refused where
//! it would have run.
//!
//! Nothing names a table or a query.

use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use arrow::array::{Array, BooleanArray};
use arrow::compute::{BatchCoalescer, filter_record_batch};
use arrow::record_batch::RecordBatch;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, Result};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource_parquet::source::ParquetSource;
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion_physical_expr::utils::{conjunction, reassign_expr_columns, split_conjunction};
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    displayable, replace_children_if_necessary,
};
use datafusion_session::PhysicalOptimizerRule;
use futures::{Stream, StreamExt, TryStreamExt};

/// Shares the decode of scans a statement reads more than once, within a pool of `pool_bytes`.
#[derive(Debug)]
pub struct SharedScans {
    pub pool_bytes: u64,
}

/// The statement's reads of one set of columns and the buffers they share, a partition at a time.
struct Group {
    slots: Vec<Mutex<Slot>>,
    /// Nodes in the group beyond the one that drives.
    readers: usize,
    /// What the group's buffers hold across partitions, and the most they may.
    held: Arc<AtomicU64>,
    keep_bytes: u64,
    /// The pool as a whole may not be fuller than this once a batch is kept.
    pool_cap: u64,
}

impl fmt::Debug for Group {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Group({} partitions)", self.slots.len())
    }
}

enum Slot {
    /// Not read yet.
    Idle,
    /// A driver is reading it.
    Driving,
    /// Read to the end and kept, for `left` more readers.
    Kept { held: Arc<Held>, left: usize },
    /// Nothing to keep: refused, dropped early, or every reader has had it.
    Spent,
}

/// A partition's kept batches, and the charge for them.
struct Held {
    batches: Vec<RecordBatch>,
    reservation: MemoryReservation,
    total: Arc<AtomicU64>,
}

impl Held {
    fn keep(&mut self, batch: &RecordBatch, ctx: &TaskContext, group: &Group) -> bool {
        let size = batch.get_array_memory_size() as u64;
        let pool = ctx.memory_pool();
        if pool.reserved() as u64 + size > group.pool_cap {
            return false;
        }
        if group.held.fetch_add(size, Ordering::SeqCst) + size > group.keep_bytes {
            group.held.fetch_sub(size, Ordering::SeqCst);
            return false;
        }
        if self.reservation.try_grow(size as usize).is_err() {
            group.held.fetch_sub(size, Ordering::SeqCst);
            return false;
        }
        self.batches.push(batch.clone());
        true
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.total
            .fetch_sub(self.reservation.size() as u64, Ordering::SeqCst);
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The scan under a filter, if it is a Parquet scan with no limit.
fn parquet_under(
    filter: &FilterExec,
) -> Option<(&DataSourceExec, &FileScanConfig, &ParquetSource)> {
    if filter.fetch().is_some() {
        return None;
    }
    let scan = filter
        .input()
        .downcast_ref::<DataSourceExec>()
        .or_else(|| {
            let c = filter.input();
            (c.name() == "CancelExec")
                .then(|| c.children()[0].downcast_ref::<DataSourceExec>())
                .flatten()
        })?;
    let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
    if config.limit.is_some() {
        return None;
    }
    let source = config.file_source().downcast_ref::<ParquetSource>()?;
    Some((scan, config, source))
}

/// The read the group shares, and the dynamic filters this member applies to what it hands on.
type Bare = (Arc<dyn ExecutionPlan>, Vec<Arc<dyn PhysicalExpr>>);

/// `filter` with the scan's dynamic filters taken off it and its row filter turned off, which is
/// the read that is the same for every member of a group, and the dynamic filters that the scan
/// applied to its rows as it decoded.
fn bare(node: &Arc<dyn ExecutionPlan>) -> Result<Option<Bare>> {
    let Some(filter) = node.downcast_ref::<FilterExec>() else {
        return Ok(None);
    };
    let Some((_, config, source)) = parquet_under(filter) else {
        return Ok(None);
    };
    let Some(predicate) = source.filter() else {
        return Ok(None);
    };
    let (dynamic, fixed): (Vec<_>, Vec<_>) = split_conjunction(&predicate)
        .into_iter()
        .map(Arc::clone)
        .partition(|c| c.is::<DynamicFilterPhysicalExpr>());
    // Reaching the rows is what the reader does for these; off, they only prune row groups.
    let applied = if source.pushdown_filters() {
        dynamic
    } else {
        Vec::new()
    };
    let source = match fixed.is_empty() {
        true => source.clone().with_pushdown_filters(false),
        false => source
            .clone()
            .with_predicate(conjunction(fixed))
            .with_pushdown_filters(false),
    };
    let config = FileScanConfigBuilder::from(config.clone())
        .with_source(Arc::new(source))
        .with_preserve_order(true)
        .build();
    let bare = over(node, filter, config)?;
    // Over the filter's output, which is what the node hands on.
    let schema = bare.schema();
    let applied = applied
        .into_iter()
        .filter_map(|e| reassign_expr_columns(e, &schema).ok())
        .collect();
    Ok(Some((bare, applied)))
}

/// `node`, the filter `filter`, over a scan of `config`.
fn over(
    node: &Arc<dyn ExecutionPlan>,
    filter: &FilterExec,
    config: FileScanConfig,
) -> Result<Arc<dyn ExecutionPlan>> {
    let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    // A cancellable scan, with the check kept.
    let scan = match filter.input().name() == "CancelExec" {
        true => replace_children_if_necessary(Arc::clone(filter.input()), vec![scan])?,
        false => scan,
    };
    replace_children_if_necessary(Arc::clone(node), vec![scan])
}

/// `node` with each partition of its scan reading its own files and no other's. DataFusion's scan
/// otherwise has its partitions take files from one queue, so what a partition reads depends on
/// which others are running: a reader taking some partitions from the buffer and the rest from the
/// files then read rows twice (#435).
fn own_files(node: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let Some(filter) = node.downcast_ref::<FilterExec>() else {
        return Ok(Arc::clone(node));
    };
    let Some((_, config, _)) = parquet_under(filter) else {
        return Ok(Arc::clone(node));
    };
    let config = FileScanConfigBuilder::from(config.clone())
        .with_preserve_order(true)
        .build();
    over(node, filter, config)
}

impl PhysicalOptimizerRule for SharedScans {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut counts: HashMap<String, usize> = HashMap::new();
        plan.apply(|p| {
            if let Some((bare, _)) = bare(p)? {
                *counts.entry(key(&bare)).or_default() += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        counts.retain(|_, n| *n > 1);
        if counts.is_empty() {
            return Ok(plan);
        }
        let mut groups: HashMap<String, Arc<Group>> = HashMap::new();
        let keep_bytes = self.pool_bytes / 8 * 3;
        let pool_cap = self.pool_bytes / 2;
        Ok(plan
            .transform_up(|p| {
                let Some((bare, applied)) = bare(&p)? else {
                    return Ok(Transformed::no(p));
                };
                let k = key(&bare);
                let Some(&members) = counts.get(&k) else {
                    return Ok(Transformed::no(p));
                };
                let partitions = p.output_partitioning().partition_count();
                if bare.output_partitioning().partition_count() != partitions {
                    return Ok(Transformed::no(p));
                }
                let group = Arc::clone(groups.entry(k).or_insert_with(|| {
                    Arc::new(Group {
                        slots: (0..partitions).map(|_| Mutex::new(Slot::Idle)).collect(),
                        readers: members - 1,
                        held: Arc::new(AtomicU64::new(0)),
                        keep_bytes,
                        pool_cap,
                    })
                }));
                if group.slots.len() != partitions {
                    return Ok(Transformed::no(p));
                }
                Ok(Transformed::yes(Arc::new(SharedScanExec {
                    source: bare,
                    fallback: own_files(&p)?,
                    filter: (!applied.is_empty()).then(|| conjunction(applied)),
                    group,
                    metrics: ExecutionPlanMetricsSet::new(),
                })))
            })?
            .data)
    }

    fn name(&self) -> &str {
        "shared_scans"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// What two reads must have in common: the files, the columns, the filters, the output.
fn key(bare: &Arc<dyn ExecutionPlan>) -> String {
    format!("{}", displayable(bare.as_ref()).indent(false))
}

/// A filter over a Parquet scan that shares the scan's decode with the others of its group.
#[derive(Debug)]
pub(super) struct SharedScanExec {
    /// The read every member of the group shares, without the scan's dynamic filters.
    source: Arc<dyn ExecutionPlan>,
    /// The read as it was, for a member that finds the buffer unavailable.
    fallback: Arc<dyn ExecutionPlan>,
    /// The dynamic filters the scan applied to its rows, over the output.
    filter: Option<Arc<dyn PhysicalExpr>>,
    group: Arc<Group>,
    metrics: ExecutionPlanMetricsSet,
}

impl DisplayAs for SharedScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match &self.filter {
            Some(e) => write!(f, "SharedScanExec: filter={e}"),
            None => write!(f, "SharedScanExec"),
        }
    }
}

enum Plan {
    Drive,
    Read(Arc<Held>),
    Fallback,
}

impl ExecutionPlan for SharedScanExec {
    fn name(&self) -> &str {
        "SharedScanExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.fallback.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.source, &self.fallback]
    }
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let fallback = children.pop().expect("two children");
        let source = children.pop().expect("two children");
        Ok(Arc::new(Self {
            source,
            fallback,
            filter: self.filter.clone(),
            group: Arc::clone(&self.group),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.fallback.schema();
        let source = Arc::clone(&self.source);
        let fallback = Arc::clone(&self.fallback);
        let filter = self.filter.clone();
        let group = Arc::clone(&self.group);
        let metric =
            |name: &'static str| MetricBuilder::new(&self.metrics).counter(name, partition);
        let (drove, shared, fell_back, refused) = (
            metric("shared_drove"),
            metric("shared_read"),
            metric("shared_fell_back"),
            metric("shared_refused"),
        );
        let rows = ctx.session_config().batch_size().max(1);
        // Chosen when first polled, not when the stream is made: a join makes its probe's stream
        // before it has built, and the read that comes first must be the one that is polled first.
        let start = async move {
            let plan = {
                let mut slot = lock(&group.slots[partition]);
                match std::mem::replace(&mut *slot, Slot::Driving) {
                    Slot::Idle => Plan::Drive,
                    Slot::Kept { held, left } => {
                        if left > 1 {
                            *slot = Slot::Kept {
                                held: Arc::clone(&held),
                                left: left - 1,
                            };
                        } else {
                            *slot = Slot::Spent;
                        }
                        Plan::Read(held)
                    }
                    other => {
                        *slot = other;
                        Plan::Fallback
                    }
                }
            };
            let stream: SendableRecordBatchStream = match plan {
                Plan::Fallback => {
                    fell_back.add(1);
                    return fallback.execute(partition, ctx);
                }
                Plan::Read(held) => {
                    shared.add(1);
                    let schema = fallback.schema();
                    // The charge lives as long as the last reader of the buffer does.
                    let kept = futures::stream::iter(0..held.batches.len())
                        .map(move |i| Ok(held.batches[i].clone()));
                    Box::pin(RecordBatchStreamAdapter::new(schema, kept))
                }
                Plan::Drive => {
                    drove.add(1);
                    let held = Held {
                        batches: Vec::new(),
                        reservation: MemoryConsumer::new(format!("SharedScanExec[{partition}]"))
                            .register(ctx.memory_pool()),
                        total: Arc::clone(&group.held),
                    };
                    let inner = match source.execute(partition, Arc::clone(&ctx)) {
                        Ok(s) => s,
                        Err(e) => {
                            *lock(&group.slots[partition]) = Slot::Spent;
                            return Err(e);
                        }
                    };
                    Box::pin(Driver {
                        schema: inner.schema(),
                        inner,
                        held: Some(held),
                        group: Arc::clone(&group),
                        partition,
                        ctx,
                        refused,
                        finished: false,
                    })
                }
            };
            Ok(match filter {
                None => stream,
                Some(expr) => {
                    let schema = stream.schema();
                    Box::pin(RecordBatchStreamAdapter::new(
                        schema.clone(),
                        Filtered {
                            inner: stream,
                            expr,
                            coalescer: BatchCoalescer::new(schema, rows),
                            done: false,
                        },
                    )) as SendableRecordBatchStream
                }
            })
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::once(start).try_flatten(),
        )))
    }
}

/// The group's first read of a partition: its batches pass on, and are kept while they fit.
struct Driver {
    schema: arrow::datatypes::SchemaRef,
    inner: SendableRecordBatchStream,
    held: Option<Held>,
    group: Arc<Group>,
    partition: usize,
    ctx: Arc<TaskContext>,
    refused: datafusion_physical_plan::metrics::Count,
    finished: bool,
}

impl Stream for Driver {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        match this.inner.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                if let Some(held) = &mut this.held
                    && !held.keep(&batch, &this.ctx, &this.group)
                {
                    this.held = None;
                    this.refused.add(1);
                }
                Poll::Ready(Some(Ok(batch)))
            }
            Poll::Ready(None) => {
                this.finished = true;
                let mut slot = lock(&this.group.slots[this.partition]);
                *slot = match this.held.take() {
                    Some(held) if this.group.readers > 0 => Slot::Kept {
                        held: Arc::new(held),
                        left: this.group.readers,
                    },
                    _ => Slot::Spent,
                };
                Poll::Ready(None)
            }
            other => other,
        }
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        // Read to the end, it left the slot as it should be; otherwise nothing was read in full.
        if !self.finished {
            *lock(&self.group.slots[self.partition]) = Slot::Spent;
        }
    }
}

impl datafusion_physical_plan::RecordBatchStream for Driver {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// `inner`'s rows that `expr` keeps, in batches of the batch size.
struct Filtered {
    inner: SendableRecordBatchStream,
    expr: Arc<dyn PhysicalExpr>,
    coalescer: BatchCoalescer,
    done: bool,
}

impl Stream for Filtered {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            if let Some(batch) = this.coalescer.next_completed_batch() {
                return Poll::Ready(Some(Ok(batch)));
            }
            if this.done {
                return Poll::Ready(None);
            }
            let pushed = match this.inner.poll_next_unpin(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(batch))) => keep(&this.expr, &batch)
                    .and_then(|kept| this.coalescer.push_batch(kept).map_err(Into::into)),
                Poll::Ready(Some(Err(e))) => {
                    this.done = true;
                    return Poll::Ready(Some(Err(e)));
                }
                Poll::Ready(None) => {
                    this.done = true;
                    this.coalescer.finish_buffered_batch().map_err(Into::into)
                }
            };
            if let Err(e) = pushed {
                this.done = true;
                return Poll::Ready(Some(Err(e)));
            }
        }
    }
}

fn keep(expr: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> Result<RecordBatch> {
    let mask = expr.evaluate(batch)?.into_array(batch.num_rows())?;
    let mask = mask
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("a dynamic filter that is not a boolean".into())
        })?;
    Ok(filter_record_batch(batch, mask)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_datasource::PartitionedFile;
    use datafusion_datasource::file_groups::FileGroup;
    use datafusion_execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion_execution::object_store::ObjectStoreUrl;
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_expr::Operator;
    use datafusion_physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion_physical_plan::union::UnionExec;

    fn batch(rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1i64; rows]))]).unwrap()
    }

    fn group(keep_bytes: u64, pool_cap: u64) -> Arc<Group> {
        Arc::new(Group {
            slots: vec![Mutex::new(Slot::Idle)],
            readers: 1,
            held: Arc::new(AtomicU64::new(0)),
            keep_bytes,
            pool_cap,
        })
    }

    fn held(g: &Group, ctx: &TaskContext) -> Held {
        Held {
            batches: Vec::new(),
            reservation: MemoryConsumer::new("test").register(ctx.memory_pool()),
            total: Arc::clone(&g.held),
        }
    }

    fn context(pool: usize) -> TaskContext {
        let env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(pool)) as Arc<dyn MemoryPool>)
            .build_arc()
            .unwrap();
        TaskContext::default().with_runtime(env)
    }

    #[test]
    fn a_group_keeps_batches_up_to_its_share_and_charges_the_pool() {
        let b = batch(1000);
        let size = b.get_array_memory_size() as u64;
        let ctx = context(1 << 20);
        let g = group(2 * size, 1 << 20);
        let mut h = held(&g, &ctx);
        assert!(h.keep(&b, &ctx, &g));
        assert!(h.keep(&b, &ctx, &g));
        assert!(!h.keep(&b, &ctx, &g), "a third is over the group's share");
        assert_eq!(ctx.memory_pool().reserved() as u64, 2 * size);
        assert_eq!(g.held.load(Ordering::SeqCst), 2 * size);
        drop(h);
        assert_eq!(ctx.memory_pool().reserved(), 0);
        assert_eq!(g.held.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_fuller_pool_keeps_nothing() {
        let b = batch(1000);
        let size = b.get_array_memory_size() as u64;
        let ctx = context(1 << 20);
        let other = MemoryConsumer::new("other").register(ctx.memory_pool());
        other.grow(900_000);
        let g = group(10 * size, 900_000 + size - 1);
        let mut h = held(&g, &ctx);
        assert!(!h.keep(&b, &ctx, &g), "the pool is over the cap with it");
        assert_eq!(g.held.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_pool_that_refuses_keeps_nothing_and_counts_nothing() {
        let b = batch(1000);
        let size = b.get_array_memory_size() as u64;
        let ctx = context(size as usize - 1);
        let g = group(10 * size, 10 * size);
        let mut h = held(&g, &ctx);
        assert!(!h.keep(&b, &ctx, &g));
        assert_eq!(g.held.load(Ordering::SeqCst), 0);
    }

    // Q21's shape on a generated table, through the engine.
    use crate::{Budget, Engine};
    use parquet::arrow::ArrowWriter;
    use std::path::Path;

    const KEYS: i64 = 400_000;

    /// Each key twice. `s` differs within an odd key; `r > c` holds for the first row of every key,
    /// and for the second of those divisible by 3.
    fn write(path: &Path) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("s", DataType::Int64, false),
            Field::new("c", DataType::Int64, false),
            Field::new("r", DataType::Int64, false),
        ]));
        let mut w =
            ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema.clone(), None)
                .unwrap();
        for pass in 0..2i64 {
            let k: Vec<i64> = (0..KEYS).map(|i| (i * 7919) % KEYS).collect();
            let s: Vec<i64> = k
                .iter()
                .map(|k| if k % 2 == 0 { 5 } else { pass })
                .collect();
            let c = vec![10i64; k.len()];
            let r: Vec<i64> = k
                .iter()
                .map(|k| if pass == 0 || k % 3 == 0 { 11 } else { 9 })
                .collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(k)),
                    Arc::new(Int64Array::from(s)),
                    Arc::new(Int64Array::from(c)),
                    Arc::new(Int64Array::from(r)),
                ],
            )
            .unwrap();
            w.write(&batch).unwrap();
        }
        w.close().unwrap();
    }

    /// The keys the asking side is joined to, a thousandth of them, which the join's filter hands to
    /// the first read of `t`.
    fn write_keys(path: &Path) {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let mut w =
            ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema.clone(), None)
                .unwrap();
        let k: Vec<i64> = (0..KEYS).filter(|k| k % 1000 == 1).collect();
        w.write(&RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(k))]).unwrap())
            .unwrap();
        w.close().unwrap();
    }

    /// TPC-H Q21's three reads of one table: the late rows of the asking side, a key's other rows, and
    /// its other late rows.
    const Q21_SHAPE: &str = "SELECT count(*) AS n FROM t l1, d WHERE d.k = l1.k AND l1.r > l1.c \
        AND EXISTS (SELECT 1 FROM t l2 WHERE l2.k = l1.k AND l2.s <> l1.s) \
        AND NOT EXISTS (SELECT 1 FROM t l3 WHERE l3.k = l1.k AND l3.s <> l1.s AND l3.r > l3.c)";

    fn engine(file: &Path, memory_bytes: usize, spill: &Path) -> Engine {
        let d = file.with_file_name("d.parquet");
        write_keys(&d);
        Engine::builder()
            .parquet(file, "t")
            .parquet(&d, "d")
            .budget(Budget {
                memory_bytes,
                threads: 4,
                spill: Some((spill.to_path_buf(), 4 << 30)),
            })
            .open()
            .unwrap()
    }

    fn count(e: &Engine, sql: &str) -> i64 {
        let b = e.sql(sql).unwrap();
        b[0].column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    }

    fn analyzed(e: &Engine, sql: &str) -> String {
        let b = e.sql(&format!("EXPLAIN ANALYZE {sql}")).unwrap();
        arrow::util::pretty::pretty_format_batches(&b)
            .unwrap()
            .to_string()
    }

    /// A metric summed over the plan's nodes.
    fn metric(plan: &str, name: &str) -> u64 {
        plan.match_indices(&format!("{name}="))
            .map(|(at, _)| {
                plan[at + name.len() + 1..]
                    .chars()
                    .take_while(|c| c.is_ascii_digit())
                    .collect::<String>()
                    .parse::<u64>()
                    .unwrap()
            })
            .sum()
    }

    /// Rows `l1` keeps. An even key's two rows share a supplier, so neither has another. An odd key's
    /// first row is late, and has the second as another supplier's row; it is kept unless the second is
    /// late too, which it is when `k % 3 == 0`. The second row is late only then, and the first, late
    /// and of another supplier, is there for it, so it is not kept.
    fn expected() -> i64 {
        (0..KEYS)
            .filter(|k| k % 1000 == 1 && k % 2 == 1 && k % 3 != 0)
            .count() as i64
    }

    /// A scan of `files`, one to a partition, under a filter that keeps every row.
    fn late_rows(files: &[std::path::PathBuf]) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let k: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let keep: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(k, Operator::GtEq, lit(0i64)));
        let source = ParquetSource::new(Arc::clone(&schema)).with_predicate(Arc::clone(&keep));
        let groups = files
            .iter()
            .map(|f| {
                let size = std::fs::metadata(f).unwrap().len();
                FileGroup::new(vec![PartitionedFile::new(f.to_str().unwrap(), size)])
            })
            .collect();
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_file_groups(groups)
                .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        Arc::new(FilterExec::try_new(keep, scan).unwrap())
    }

    /// A batch from each partition of `node` in turn until all have ended, as partitions that run
    /// side by side read; or, `one_at_a_time`, each partition to its end before the next starts.
    async fn rows(node: &Arc<dyn ExecutionPlan>, one_at_a_time: bool) -> usize {
        let ctx = Arc::new(TaskContext::default());
        let mut streams: Vec<_> = (0..4)
            .map(|p| Some(node.execute(p, Arc::clone(&ctx)).unwrap()))
            .collect();
        let mut rows = 0;
        while streams.iter().any(Option::is_some) {
            for slot in &mut streams {
                while let Some(stream) = slot {
                    match stream.try_next().await.unwrap() {
                        Some(b) => rows += b.num_rows(),
                        None => *slot = None,
                    }
                    if !one_at_a_time {
                        break;
                    }
                }
            }
        }
        rows
    }

    /// The reader finds some partitions kept and others not, and reads the others from the files:
    /// it must get those partitions' files and no more, however the driver's partitions ran.
    #[tokio::test]
    async fn a_reader_of_partly_kept_partitions_reads_each_row_once() {
        // A full batch to a file, so the filter hands one on without waiting for the next file.
        const ROWS: usize = 8192;
        let tmp = tempfile::tempdir().unwrap();
        let files: Vec<_> = (0..4)
            .map(|i| {
                let path = tmp.path().join(format!("{i}.parquet"));
                let b = batch(ROWS);
                let file = std::fs::File::create(&path).unwrap();
                let mut w = ArrowWriter::try_new(file, b.schema(), None).unwrap();
                w.write(&b).unwrap();
                w.close().unwrap();
                path
            })
            .collect();
        let rule = SharedScans {
            pool_bytes: 1 << 30,
        };
        for one_at_a_time in [false, true] {
            let union = UnionExec::try_new(vec![late_rows(&files), late_rows(&files)]).unwrap();
            let plan = rule.optimize(union, &ConfigOptions::new()).unwrap();
            let [first, second] = plan.children()[..] else {
                panic!("two reads");
            };
            assert_eq!(rows(first, one_at_a_time).await, 4 * ROWS);
            let driven = first.downcast_ref::<SharedScanExec>().expect("shared");
            for slot in &driven.group.slots[..2] {
                *lock(slot) = Slot::Spent;
            }
            let read = rows(second, true).await;
            assert_eq!(read, 4 * ROWS, "driver one at a time: {one_at_a_time}");
        }
    }

    #[test]
    fn two_reads_of_one_table_decode_once() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("t.parquet");
        write(&file);
        let spill = tmp.path().join("spill");
        std::fs::create_dir(&spill).unwrap();
        let e = engine(&file, 512 << 20, &spill);
        let plan = analyzed(&e, Q21_SHAPE);
        assert!(plan.contains("SharedScanExec"), "{plan}");
        assert!(metric(&plan, "shared_read") > 0, "{plan}");
        assert_eq!(metric(&plan, "shared_fell_back"), 0, "{plan}");
        assert_eq!(count(&e, Q21_SHAPE), expected());
    }
}
