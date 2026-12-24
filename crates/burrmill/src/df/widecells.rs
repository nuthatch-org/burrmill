//! The byte guard for wide cells under a budget (nuthatch #1650, burrmill #518).
//!
//! A projection is not a pool consumer: 8,192 cells of 100 kB are one 781 MiB batch, whole before
//! the caller can cap the answer. A projection that builds values is therefore evaluated over a
//! slice of its input at a time, sized from the bytes per row the slice before it produced, so a
//! batch of its output stays within [`batch_bytes`]. Narrow values keep the input's own batches.

use std::sync::Arc;

use arrow::array::{Array, AsArray, UInt32Array};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DataFusionError, Result};
use datafusion_execution::memory_pool::MemoryLimit;
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{Column, Literal};
use datafusion_physical_expr::projection::ProjectionExpr;
use datafusion_physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_session::PhysicalOptimizerRule;
use futures::StreamExt;

use super::bound::{Limits, holds_charged};

/// The rows evaluated before anything is known of how wide the output is.
const PROBE_ROWS: usize = 8;
/// A slice is at most this many times the one before it, so a few narrow rows do not vouch for a
/// whole batch.
const GROWTH: usize = 8;
/// The least a batch is cut to in bytes, however small the pool.
const MIN_BATCH_BYTES: usize = 1 << 20;

/// The most bytes a guarded batch aims to hold: a sixteenth of a thread's share of the pool.
fn batch_bytes(pool: MemoryLimit, threads: usize) -> usize {
    match pool {
        MemoryLimit::Finite(bytes) => (bytes / threads.max(1) / 16).max(MIN_BATCH_BYTES),
        _ => usize::MAX,
    }
}

/// Puts [`WideProjectionExec`] where a projection builds variable-width values.
#[derive(Debug)]
pub struct WideCells(pub Arc<Limits>);

impl PhysicalOptimizerRule for WideCells {
    fn name(&self) -> &str {
        "wide_cells"
    }
    fn schema_check(&self) -> bool {
        true
    }
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        guard(plan, &self.0)
    }
}

#[recursive::recursive]
fn guard(plan: Arc<dyn ExecutionPlan>, limits: &Arc<Limits>) -> Result<Arc<dyn ExecutionPlan>> {
    let children: Vec<_> = plan.children().into_iter().cloned().collect();
    let guarded = children
        .iter()
        .map(|c| guard(Arc::clone(c), limits))
        .collect::<Result<Vec<_>>>()?;
    let changed = children
        .iter()
        .zip(&guarded)
        .any(|(a, b)| !Arc::ptr_eq(a, b));
    let plan = if changed {
        datafusion_physical_plan::replace_children_if_necessary(plan, guarded)?
    } else {
        plan
    };
    let Some(projection) = plan.downcast_ref::<ProjectionExec>() else {
        return Ok(plan);
    };
    let schema = projection.schema();
    let builds =
        projection.expr().iter().zip(schema.fields()).any(|(e, f)| {
            !e.expr.is::<Column>() && !e.expr.is::<Literal>() && variable(f.data_type())
        });
    if !builds {
        return Ok(plan);
    }
    Ok(Arc::new(WideProjectionExec {
        inner: projection.clone(),
        limits: Arc::clone(limits),
        metrics: ExecutionPlanMetricsSet::new(),
    }))
}

/// Whether a value of `t` can be of any size.
fn variable(t: &DataType) -> bool {
    match t {
        DataType::Dictionary(_, v) => variable(v),
        t => !t.is_primitive() && !matches!(t, DataType::Boolean | DataType::Null),
    }
}

/// A [`ProjectionExec`] whose output batches are held to [`batch_bytes`].
#[derive(Debug)]
pub struct WideProjectionExec {
    inner: ProjectionExec,
    limits: Arc<Limits>,
    metrics: ExecutionPlanMetricsSet,
}

impl DisplayAs for WideProjectionExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Wide")?;
        self.inner.fmt_as(t, f)
    }
}

impl ExecutionPlan for WideProjectionExec {
    fn name(&self) -> &str {
        "WideProjectionExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.inner.children()
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.inner.apply_expressions(f)
    }
    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = children.pop().expect("one child");
        Ok(Arc::new(Self {
            inner: ProjectionExec::try_new(self.inner.expr().to_vec(), input)?,
            limits: Arc::clone(&self.limits),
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
        let target = batch_bytes(
            ctx.memory_pool().memory_limit(),
            ctx.session_config().target_partitions(),
        );
        let exprs: Arc<[ProjectionExpr]> = self.inner.expr().into();
        let schema = self.inner.schema();
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let input = self.inner.input().execute(partition, ctx)?;
        let out = Arc::clone(&schema);
        let state = Slices {
            input,
            batch: None,
            at: 0,
            width: None,
            last: 0,
            exprs,
            schema,
            target,
            limits: Arc::clone(&self.limits),
            metrics,
        };
        let stream = futures::stream::try_unfold(state, |mut s| async move {
            Ok(s.next().await?.map(|b| (b, s)))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(out, stream)))
    }
}

/// One partition's input, evaluated a slice at a time as the output is read.
struct Slices {
    input: SendableRecordBatchStream,
    /// The input batch being sliced, and the rows of it already evaluated.
    batch: Option<RecordBatch>,
    at: usize,
    /// Bytes per output row, as the last slice found them.
    width: Option<usize>,
    /// The rows of that slice.
    last: usize,
    exprs: Arc<[ProjectionExpr]>,
    schema: SchemaRef,
    target: usize,
    limits: Arc<Limits>,
    metrics: BaselineMetrics,
}

impl Slices {
    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        let batch = match &self.batch {
            Some(b) => b.clone(),
            None => match self.input.next().await {
                Some(b) => {
                    let b = b?;
                    self.at = 0;
                    self.batch = Some(b.clone());
                    b
                }
                None => {
                    self.metrics.done();
                    return Ok(None);
                }
            },
        };
        let _timer = self.metrics.elapsed_compute().timer();
        // Slices are joined until they make half a batch, so the probe and the last rows of an
        // input batch are not batches of their own, and narrow values keep the input's batches.
        let mut parts = Vec::new();
        let mut bytes = 0;
        while self.at < batch.num_rows() && (parts.is_empty() || bytes < self.target / 2) {
            let left = batch.num_rows() - self.at;
            let mut rows = match self.width {
                None => PROBE_ROWS.min(left),
                Some(width) => {
                    let fit = (self.target.saturating_sub(bytes) / width.max(1))
                        .clamp(1, self.last.saturating_mul(GROWTH).max(1));
                    match left {
                        _ if left <= fit => left,
                        _ if left < fit.saturating_mul(2) => left.div_ceil(2),
                        _ => fit,
                    }
                }
            };
            let out = loop {
                match evaluate(&self.exprs, &self.schema, &batch, self.at, rows) {
                    Ok(out) => break out,
                    // Rows wider than the ones before them: the pool refused what they would
                    // build, and nothing of it was handed on, so fewer are tried.
                    Err(e)
                        if rows > 1
                            && matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)) =>
                    {
                        rows /= 2;
                    }
                    Err(e) => return Err(e),
                }
            };
            let built: usize = out.columns().iter().map(|c| held(c.as_ref())).sum();
            self.width = Some(built.div_ceil(rows.max(1)));
            self.last = rows;
            bytes += built;
            self.at += rows;
            parts.push(out);
        }
        if self.at >= batch.num_rows() {
            self.batch = None;
        }
        let whole = parts.len() == 1 && parts[0].num_rows() == batch.num_rows();
        let out = match parts.as_slice() {
            [one] => one.clone(),
            _ => concat_batches(&self.schema, &parts)?,
        };
        // A part of a batch holds copies, which nothing has charged.
        let out = if whole {
            out
        } else {
            self.charged(&batch, &parts, out)?
        };
        self.metrics.output_rows().add(out.num_rows());
        Ok(Some(out))
    }

    /// `out`, copied or joined from `batch`'s rows, with its computed columns, and those passed
    /// through from a built value, charged to the pool.
    fn charged(
        &self,
        batch: &RecordBatch,
        parts: &[RecordBatch],
        out: RecordBatch,
    ) -> Result<RecordBatch> {
        let columns = self
            .exprs
            .iter()
            .zip(out.columns())
            .enumerate()
            .map(|(i, (e, column))| {
                // What the copy shares with a part or the input is charged there.
                let mut sources: Vec<_> = parts.iter().map(|p| Arc::clone(p.column(i))).collect();
                if let Some(c) = e.expr.downcast_ref::<Column>() {
                    let source = batch.column(c.index());
                    if !holds_charged(source) {
                        return Ok(Arc::clone(column));
                    }
                    sources.push(Arc::clone(source));
                }
                self.limits.keep_copy(Arc::clone(column), &sources)
            })
            .collect::<Result<Vec<_>>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(out.num_rows()));
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &options,
        )?)
    }
}

/// The bytes of `a`'s own rows: a slice does not count the rest of its buffers.
fn held(a: &dyn Array) -> usize {
    if let Some(v) = a.as_string_view_opt() {
        return 16 * v.len() + v.total_buffer_bytes_used();
    }
    if let Some(v) = a.as_binary_view_opt() {
        return 16 * v.len() + v.total_buffer_bytes_used();
    }
    a.to_data()
        .get_slice_memory_size()
        .unwrap_or_else(|_| a.get_array_memory_size())
}

/// `exprs` over `rows` rows of `batch` from `at`. A part of a batch is copied, not sliced: an
/// operator holding a slice of a column passed through is charged its whole buffer.
fn evaluate(
    exprs: &[ProjectionExpr],
    schema: &SchemaRef,
    batch: &RecordBatch,
    at: usize,
    rows: usize,
) -> Result<RecordBatch> {
    let part = if rows == batch.num_rows() {
        batch.clone()
    } else if batch.num_columns() == 0 {
        batch.slice(at, rows)
    } else {
        let indices = UInt32Array::from_iter_values((at as u32)..((at + rows) as u32));
        arrow::compute::take_record_batch(batch, &indices)?
    };
    let columns = exprs
        .iter()
        .map(|e| e.expr.evaluate(&part)?.into_array(rows))
        .collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &options,
    )?)
}
