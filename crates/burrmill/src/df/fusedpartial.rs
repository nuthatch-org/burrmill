//! `FusedPartial`: a partial aggregate that takes the filter below it as a selection.
//!
//! `Partial <- Projection <- Filter <- scan` builds a filtered batch of every column the aggregate
//! reads, then a projected one, before the first row is added to a group. TPC-H Q1 keeps 98.6% of
//! 59 M rows, so the filter copies nearly all of them and the projection writes them again.
//!
//! Here the predicate becomes a mask over the unfiltered batch and nothing is copied for it:
//!
//! * the group keys are the only columns filtered, because a group must not be opened for a row
//!   the filter dropped;
//! * every accumulator is given the mask as its filter, so it skips the dropped rows;
//! * a computed expression (`checked_mul(l_extendedprice, 1 - l_discount)`) is evaluated over all
//!   the rows, dropped ones too. If that fails, the batch is evaluated again from the filtered
//!   columns, which is what the plan did before, so a row the filter dropped cannot make a
//!   statement refuse that it would have answered with the filter first.
//!
//! A batch that keeps under three quarters of its rows is filtered first, as `FilterExec` would:
//! evaluating over rows about to be dropped would cost more than the copy. The rule leaves a
//! volatile expression alone. The state emitted is the partial aggregate's own, so the final
//! aggregate merges it unchanged. Groups are held in DataFusion's `GroupValues` and the pool is
//! charged for them; when it refuses, the groups so far are emitted as a partial state and the
//! table starts again, as the hash aggregate does.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::array::{Array, ArrayRef, BooleanArray};
use arrow::compute::{BatchCoalescer, filter, prep_null_mask_filter};
use arrow::datatypes::{Field, Schema, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, Result, internal_err};
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::{ColumnarValue, EmitTo, GroupsAccumulator, Volatility};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use datafusion_physical_plan::InputOrderMode;
use datafusion_physical_plan::aggregates::group_values::{GroupValues, new_group_values};
use datafusion_physical_plan::aggregates::order::GroupOrdering;
use datafusion_physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_session::PhysicalOptimizerRule;
use futures::{Stream, StreamExt};

use super::runninggroups::column;

#[derive(Debug)]
pub(super) struct FusedPartial;

impl PhysicalOptimizerRule for FusedPartial {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|p| {
            let Some(agg) = p.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(p));
            };
            match fuse(agg)? {
                Some(fused) => Ok(Transformed::yes(fused)),
                None => Ok(Transformed::no(p)),
            }
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "fused_partial"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn volatile(e: &Arc<dyn PhysicalExpr>) -> bool {
    e.downcast_ref::<ScalarFunctionExpr>()
        .is_some_and(|f| f.fun().signature().volatility == Volatility::Volatile)
        || e.children().into_iter().any(volatile)
}

fn fuse(partial: &AggregateExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if *partial.mode() != AggregateMode::Partial
        || !partial.group_expr().is_single()
        || partial.group_expr().expr().is_empty()
        || !matches!(partial.input_order_mode(), InputOrderMode::Linear)
        || partial.limit_options().is_some()
        || partial.aggr_expr().iter().any(|a| {
            a.is_distinct() || !a.order_bys().is_empty() || !a.groups_accumulator_supported()
        })
    {
        return Ok(None);
    }
    let (projection, filter_exec) = match partial.input().downcast_ref::<ProjectionExec>() {
        Some(p) => match p.input().downcast_ref::<FilterExec>() {
            Some(f) => (Some(p), f),
            None => return Ok(None),
        },
        None => match partial.input().downcast_ref::<FilterExec>() {
            Some(f) => (None, f),
            None => return Ok(None),
        },
    };
    if filter_exec.fetch().is_some() {
        return Ok(None);
    }
    let keys = partial.group_expr().input_exprs();
    let proj_exprs: Option<Vec<_>> =
        projection.map(|p| p.expr().iter().map(|e| Arc::clone(&e.expr)).collect());
    let out_schema = projection.map_or_else(|| filter_exec.schema(), |p| p.schema());
    if keys
        .iter()
        .cloned()
        .chain(partial.aggr_expr().iter().flat_map(|a| a.expressions()))
        .chain(partial.filter_expr().iter().flatten().cloned())
        .chain(proj_exprs.iter().flatten().cloned())
        .chain(std::iter::once(Arc::clone(filter_exec.predicate())))
        .any(|e| volatile(&e))
    {
        return Ok(None);
    }
    let key_schema = Arc::new(Schema::new(
        keys.iter()
            .enumerate()
            .map(|(i, k)| {
                Ok(Field::new(
                    format!("k{i}"),
                    k.data_type(&out_schema)?,
                    k.nullable(&out_schema)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?,
    ));
    Ok(Some(Arc::new(FusedPartialExec {
        input: Arc::clone(filter_exec.input()),
        shape: Arc::new(Shape {
            predicate: Arc::clone(filter_exec.predicate()),
            view_columns: filter_exec.projection().as_ref().map(|p| p.to_vec()),
            view_schema: filter_exec.schema(),
            proj_exprs,
            out_schema,
            group_expr: keys,
            key_schema,
            aggr_expr: partial.aggr_expr().to_vec(),
            filter_expr: partial.filter_expr().to_vec(),
            schema: partial.schema(),
        }),
        properties: Arc::clone(partial.properties()),
        metrics: ExecutionPlanMetricsSet::new(),
    })))
}

/// Below this share of a batch's rows kept, the batch is filtered before anything is computed.
const MASK_AT_LEAST: f64 = 0.75;

/// What the partial aggregate does with a batch, apart from the batches themselves.
struct Shape {
    predicate: Arc<dyn PhysicalExpr>,
    /// The filter's own projection of its input, if it had one.
    view_columns: Option<Vec<usize>>,
    view_schema: SchemaRef,
    proj_exprs: Option<Vec<Arc<dyn PhysicalExpr>>>,
    /// The projection's output schema, or the view's when there is none.
    out_schema: SchemaRef,
    group_expr: Vec<Arc<dyn PhysicalExpr>>,
    key_schema: SchemaRef,
    aggr_expr: Vec<Arc<AggregateFunctionExpr>>,
    filter_expr: Vec<Option<Arc<dyn PhysicalExpr>>>,
    /// The partial aggregate's: keys, then each aggregate's state.
    schema: SchemaRef,
}

pub(super) struct FusedPartialExec {
    /// The filter's input: the batches the scan produced.
    input: Arc<dyn ExecutionPlan>,
    shape: Arc<Shape>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for FusedPartialExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FusedPartialExec")
            .field("schema", &self.shape.schema)
            .finish()
    }
}

impl DisplayAs for FusedPartialExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let s = &self.shape;
        write!(f, "FusedPartialExec: predicate={}, groupBy=[", s.predicate)?;
        for (i, e) in s.group_expr.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{e}")?;
        }
        write!(f, "], aggr=[")?;
        for (i, e) in s.aggr_expr.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{}", e.name())?;
        }
        write!(f, "]")
    }
}

impl ExecutionPlan for FusedPartialExec {
    fn name(&self) -> &'static str {
        "FusedPartialExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let s = &self.shape;
        let aggregates = s.aggr_expr.iter().flat_map(|aggr| aggr.expressions());
        let filters = s.filter_expr.iter().flatten().cloned();
        datafusion_physical_plan::apply_expression_roots(
            std::iter::once(Arc::clone(&s.predicate))
                .chain(s.proj_exprs.iter().flatten().cloned())
                .chain(s.group_expr.iter().cloned())
                .chain(aggregates)
                .chain(filters),
            f,
        )
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(input) = children.pop() else {
            return internal_err!("FusedPartialExec expected one child");
        };
        Ok(Arc::new(FusedPartialExec {
            input,
            shape: Arc::clone(&self.shape),
            properties: Arc::clone(&self.properties),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let shape = Arc::clone(&self.shape);
        let input = self.input.execute(partition, Arc::clone(&context))?;
        let accs = shape
            .aggr_expr
            .iter()
            .map(|a| a.create_groups_accumulator())
            .collect::<Result<Vec<_>>>()?;
        let reservation = MemoryConsumer::new(format!("FusedPartialExec[{partition}]"))
            .register(context.memory_pool());
        let counter = |name| MetricBuilder::new(&self.metrics).counter(name, partition);
        let sum_avg = if std::env::var_os("BURRMILL_DISABLE_SUM_AVG_SHARE").is_some() {
            super::checked::SumAvgShare::disabled(shape.aggr_expr.len())
        } else {
            super::checked::SumAvgShare::new(
                &shape.aggr_expr,
                &shape.filter_expr,
                shape.out_schema.as_ref(),
            )
        };
        let stream = FusedStream {
            input,
            values: new_group_values(Arc::clone(&shape.key_schema), &GroupOrdering::None)?,
            shape: Arc::clone(&shape),
            accs,
            sum_avg,
            partial_state: HashMap::new(),
            ids: Vec::new(),
            coalescer: BatchCoalescer::new(
                Arc::clone(&shape.view_schema),
                context.session_config().batch_size().max(1),
            ),
            live: Vec::new(),
            dead: 0,
            reservation,
            baseline: BaselineMetrics::new(&self.metrics, partition),
            skipped: counter("batches_skipped"),
            masked: counter("batches_masked"),
            filtered: counter("batches_filtered"),
            retried: counter("batches_retried"),
            emitted_early: counter("emitted_early"),
            batch_size: context.session_config().batch_size().max(1),
            pending: VecDeque::new(),
            done: false,
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&shape.schema),
            stream,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

struct FusedStream {
    input: SendableRecordBatchStream,
    shape: Arc<Shape>,
    values: Box<dyn GroupValues>,
    accs: Vec<Box<dyn GroupsAccumulator>>,
    sum_avg: super::checked::SumAvgShare,
    partial_state: HashMap<usize, Vec<ArrayRef>>,
    ids: Vec<usize>,
    /// What the filter kept of the batches it was applied to first.
    coalescer: BatchCoalescer,
    /// Per group: a row was added to it.
    live: Vec<bool>,
    /// Groups not `live`.
    dead: usize,
    reservation: MemoryReservation,
    baseline: BaselineMetrics,
    /// Batches the filter emptied; those it left with a mask; those filtered first because it
    /// kept few of them; those a mask failed on and were filtered and run again.
    skipped: Count,
    masked: Count,
    filtered: Count,
    retried: Count,
    emitted_early: Count,
    batch_size: usize,
    pending: VecDeque<RecordBatch>,
    done: bool,
}

fn boolean(value: &ColumnarValue, rows: usize) -> Result<BooleanArray> {
    let array = column(value, rows)?;
    let b = array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| DataFusionError::Internal("a filter was not boolean".into()))?;
    Ok(if b.null_count() > 0 {
        prep_null_mask_filter(b)
    } else {
        b.clone()
    })
}

/// The group keys, aggregate arguments and aggregate filters of one batch.
struct Evaluated {
    keys: Vec<ArrayRef>,
    args: Vec<Vec<ArrayRef>>,
    filters: Vec<Option<BooleanArray>>,
}

impl Shape {
    /// The batch's columns, as the aggregate reads them, over `rows` rows of the view `columns`.
    fn evaluate(&self, columns: Vec<ArrayRef>, rows: usize) -> Result<Evaluated> {
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let projected = match &self.proj_exprs {
            None => columns,
            Some(exprs) => {
                let view = RecordBatch::try_new_with_options(
                    Arc::clone(&self.view_schema),
                    columns,
                    &options,
                )?;
                exprs
                    .iter()
                    .map(|e| column(&e.evaluate(&view)?, rows))
                    .collect::<Result<Vec<_>>>()?
            }
        };
        let projected =
            RecordBatch::try_new_with_options(Arc::clone(&self.out_schema), projected, &options)?;
        let keys = self
            .group_expr
            .iter()
            .map(|e| column(&e.evaluate(&projected)?, rows))
            .collect::<Result<Vec<_>>>()?;
        let mut args = Vec::with_capacity(self.aggr_expr.len());
        for a in &self.aggr_expr {
            args.push(
                a.expressions()
                    .iter()
                    .map(|e| column(&e.evaluate(&projected)?, rows))
                    .collect::<Result<Vec<_>>>()?,
            );
        }
        let mut filters = Vec::with_capacity(self.filter_expr.len());
        for f in &self.filter_expr {
            let own = match f {
                Some(e) => Some(boolean(&e.evaluate(&projected)?, rows)?),
                None => None,
            };
            filters.push(own);
        }
        Ok(Evaluated {
            keys,
            args,
            filters,
        })
    }
}

impl FusedStream {
    fn consume(&mut self, batch: RecordBatch) -> Result<()> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        let shape = Arc::clone(&self.shape);
        let mask = boolean(&shape.predicate.evaluate(&batch)?, rows)?;
        let kept = mask.true_count();
        if kept == 0 {
            self.skipped.add(1);
            return Ok(());
        }
        let view: Vec<ArrayRef> = match &shape.view_columns {
            Some(idx) => idx.iter().map(|&i| Arc::clone(batch.column(i))).collect(),
            None => batch.columns().to_vec(),
        };
        if kept == rows {
            let e = shape.evaluate(view, rows)?;
            return self.add(e, rows, None);
        }
        if (kept as f64) >= MASK_AT_LEAST * rows as f64 {
            match shape.evaluate(view.clone(), rows) {
                Ok(e) => {
                    self.masked.add(1);
                    return self.add(e, rows, Some(&mask));
                }
                // A row the filter dropped may be what failed: answer from the rows it kept.
                Err(_) => self.retried.add(1),
            }
        } else {
            self.filtered.add(1);
        }
        // The rows it keeps, joined with the next batches' until there is a full batch, as
        // `FilterExec` does: a few rows at a time would pay each accumulator's setup again.
        let view = RecordBatch::try_new_with_options(
            Arc::clone(&shape.view_schema),
            view,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?;
        self.coalescer.push_batch_with_filter(view, &mask)?;
        self.add_coalesced()
    }

    fn add_coalesced(&mut self) -> Result<()> {
        let shape = Arc::clone(&self.shape);
        while let Some(b) = self.coalescer.next_completed_batch() {
            let rows = b.num_rows();
            let e = shape.evaluate(b.columns().to_vec(), rows)?;
            self.add(e, rows, None)?;
        }
        Ok(())
    }

    /// Adds `rows` rows; with a `selection`, only the rows it keeps count.
    ///
    /// Every row is interned, so the keys are not filtered. Group 0 is where a dropped row's value
    /// goes, so no accumulator is handed a mask: each takes the whole batch on its unfiltered
    /// path, and the group's total is never emitted. A real group's id is the key table's plus
    /// one. A key seen only on dropped rows opens a group no row was added to: `live` follows
    /// which groups have had one, and the rest are left out of what is emitted.
    fn add(&mut self, e: Evaluated, rows: usize, selection: Option<&BooleanArray>) -> Result<()> {
        let before = self.values.len();
        self.values.intern(&e.keys, &mut self.ids)?;
        debug_assert_eq!(self.ids.len(), rows);
        for id in &mut self.ids {
            *id += 1;
        }
        let opened = self.values.len() - before;
        self.live.resize(self.values.len(), selection.is_none());
        if let Some(m) = selection {
            let mut at = 0;
            for (start, end) in m.values().set_slices() {
                self.ids[at..start].fill(0);
                at = end;
            }
            self.ids[at..].fill(0);
            self.dead += opened;
        }
        if self.dead > 0 {
            for &id in &self.ids {
                if id > 0 && !self.live[id - 1] {
                    self.live[id - 1] = true;
                    self.dead -= 1;
                }
            }
        }
        let total = self.values.len() + 1;
        for (i, (acc, (arg, f))) in self
            .accs
            .iter_mut()
            .zip(e.args.iter().zip(&e.filters))
            .enumerate()
        {
            if self.sum_avg.skip_update.get(i).is_some_and(|s| *s) {
                continue;
            }
            acc.update_batch(arg, &self.ids, f.as_ref(), total)?;
        }
        self.charge()
    }

    fn held(&self) -> usize {
        self.values.size() + self.accs.iter().map(|a| a.size()).sum::<usize>()
    }

    /// Charges the pool for the groups; refused, the groups so far leave as partial state and the
    /// table starts again, which the final aggregate merges as it does any other.
    fn charge(&mut self) -> Result<()> {
        if self.reservation.try_resize(self.held()).is_ok() {
            return Ok(());
        }
        self.emitted_early.add(1);
        self.emit()?;
        self.reservation
            .try_resize(self.held())
            .map_err(|e| e.context("a fused partial aggregate's groups"))
    }

    fn emit(&mut self) -> Result<()> {
        if self.values.is_empty() {
            return Ok(());
        }
        let mut columns = self.values.emit(EmitTo::All)?;
        self.partial_state.clear();
        for (i, acc) in self.accs.iter_mut().enumerate() {
            if self.sum_avg.skip_update.get(i).is_some_and(|s| *s) {
                continue;
            }
            self.partial_state.insert(i, acc.state(EmitTo::All)?);
        }
        for (i, acc) in self.accs.iter_mut().enumerate() {
            let states = if let Some(&leader) = self.sum_avg.avg_to_sum.get(&i) {
                self.partial_state.get(&leader).cloned().ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "paired checked_avg has no checked_sum state at index {leader}"
                    ))
                })?
            } else if let Some(s) = self.partial_state.get(&i) {
                s.clone()
            } else {
                acc.state(EmitTo::All)?
            };
            // Past group 0, the dropped rows'.
            for state in states {
                columns.push(state.slice(1, state.len() - 1));
            }
        }
        self.values.clear_shrink(0);
        if self.dead > 0 {
            let live = BooleanArray::from(std::mem::take(&mut self.live));
            columns = columns
                .iter()
                .map(|c| filter(c.as_ref(), &live).map_err(DataFusionError::from))
                .collect::<Result<Vec<_>>>()?;
        }
        self.live.clear();
        self.dead = 0;
        let batch = RecordBatch::try_new(Arc::clone(&self.shape.schema), columns)?;
        let mut at = 0;
        while at < batch.num_rows() {
            let n = self.batch_size.min(batch.num_rows() - at);
            self.pending.push_back(batch.slice(at, n));
            at += n;
        }
        Ok(())
    }
}

impl Stream for FusedStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(b) = self.pending.pop_front() {
                self.baseline.record_output(b.num_rows());
                return Poll::Ready(Some(Ok(b)));
            }
            if self.done {
                return Poll::Ready(None);
            }
            match self.input.poll_next_unpin(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(batch))) => {
                    let timer = self.baseline.elapsed_compute().clone();
                    let _t = timer.timer();
                    if let Err(e) = self.consume(batch) {
                        self.done = true;
                        return Poll::Ready(Some(Err(e)));
                    }
                }
                Poll::Ready(Some(Err(e))) => {
                    self.done = true;
                    return Poll::Ready(Some(Err(e)));
                }
                Poll::Ready(None) => {
                    self.done = true;
                    let finished = self
                        .coalescer
                        .finish_buffered_batch()
                        .map_err(DataFusionError::from)
                        .and_then(|()| self.add_coalesced())
                        .and_then(|()| self.emit());
                    if let Err(e) = finished {
                        return Poll::Ready(Some(Err(e)));
                    }
                    let _ = self.reservation.try_resize(0);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::Waker;

    use arrow::array::Int64Array;
    use arrow::datatypes::DataType;
    use datafusion_common::ScalarValue;
    use datafusion_functions_aggregate::sum::sum_udaf;
    use datafusion_physical_expr::PhysicalExpr;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::{BinaryExpr, Column, Literal};
    use datafusion_physical_plan::aggregates::PhysicalGroupBy;
    use datafusion_physical_plan::streaming::{PartitionStream, StreamingTableExec};

    use super::*;

    const BATCH: usize = 8192;

    /// The same batch for ever, `Pending` after each, so that a poll of the plan above takes
    /// exactly as many batches as it needs for its next answer, or one where it has none to give.
    #[derive(Debug)]
    struct Endless(RecordBatch);

    impl PartitionStream for Endless {
        fn schema(&self) -> &SchemaRef {
            self.0.schema_ref()
        }

        fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
            let batch = self.0.clone();
            let mut ready = false;
            let stream = futures::stream::poll_fn(move |_| {
                ready = !ready;
                match ready {
                    true => Poll::Ready(Some(Ok(batch.clone()))),
                    false => Poll::Pending,
                }
            });
            Box::pin(RecordBatchStreamAdapter::new(self.0.schema(), stream))
        }
    }

    fn column(name: &str, i: usize) -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new(name, i))
    }

    fn binary(l: Arc<dyn PhysicalExpr>, op: datafusion_expr::Operator, r: i64) -> BinaryExpr {
        BinaryExpr::new(l, op, Arc::new(Literal::new(ScalarValue::Int64(Some(r)))))
    }

    /// `SELECT g, x * 3 AS y FROM t WHERE x < below`, over `t`'s endless batches of 64 groups
    /// with `x` running 0 to 7.
    fn filtered_and_projected(below: i64) -> Arc<dyn ExecutionPlan> {
        let ints = |f: fn(usize) -> usize| -> ArrayRef {
            Arc::new(Int64Array::from_iter_values(
                (0..BATCH).map(|i| f(i) as i64),
            ))
        };
        let batch =
            RecordBatch::try_from_iter([("g", ints(|i| i / 8 % 64)), ("x", ints(|i| i % 8))])
                .unwrap();
        let schema = batch.schema();
        let scan = StreamingTableExec::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Endless(batch))],
            None,
            [],
            true,
            None,
        )
        .unwrap();
        let below = binary(column("x", 1), datafusion_expr::Operator::Lt, below);
        let filter = FilterExec::try_new(Arc::new(below), Arc::new(scan)).unwrap();
        let tripled = binary(column("x", 1), datafusion_expr::Operator::Multiply, 3);
        let projection = ProjectionExec::try_new(
            [
                (column("g", 0), "g".to_string()),
                (Arc::new(tripled) as _, "y".to_string()),
            ],
            Arc::new(filter),
        )
        .unwrap();
        Arc::new(projection)
    }

    /// Filter and projection over batches, as a plan without an aggregate runs them (#660). The
    /// filter keeps half of each batch, so an output batch is two input batches joined.
    #[test]
    fn filtering_and_projecting_a_batch_allocates_a_fixed_number_of_times() {
        let plan = filtered_and_projected(4);
        let mut out = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        let mut next = || loop {
            if let Poll::Ready(batch) = out.poll_next_unpin(&mut cx) {
                break batch.unwrap().unwrap();
            }
        };
        // The first answers size the filter's buffers.
        for _ in 0..3 {
            next();
        }
        for _ in 0..3 {
            let batch = assert_allocs!(50, next());
            assert_eq!(
                (batch.num_rows(), batch.schema().field(1).name()),
                (BATCH, &"y".into())
            );
        }
    }

    /// The engine's hash-aggregate probe with its filter and projection, `FusedPartialExec`, on
    /// groups already there (#660): masked where the filter keeps 7 rows in 8, and filtered first
    /// where it keeps 1 in 2.
    #[test]
    fn a_fused_partial_batch_allocates_a_fixed_number_of_times() {
        for (below, taken, expected) in [(7, "batches_masked", 42), (4, "batches_filtered", 52)] {
            let input = filtered_and_projected(below);
            let schema = input.schema();
            let sum = AggregateExprBuilder::new(sum_udaf(), vec![column("y", 1)])
                .schema(Arc::clone(&schema))
                .alias("s")
                .build()
                .unwrap();
            let partial = AggregateExec::try_new(
                AggregateMode::Partial,
                PhysicalGroupBy::new_single(vec![(column("g", 0), "g".to_string())]),
                vec![Arc::new(sum)],
                vec![None],
                input,
                schema,
            )
            .unwrap();
            assert_eq!(partial.schema().field(1).data_type(), &DataType::Int64);
            let plan = FusedPartial
                .optimize(Arc::new(partial), &ConfigOptions::default())
                .unwrap();
            assert!(plan.is::<FusedPartialExec>(), "{}", plan.name());
            let mut out = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
            let mut cx = Context::from_waker(Waker::noop());
            // One poll, one input batch: the partial aggregate has nothing to give until the end.
            let mut take = || assert!(out.poll_next_unpin(&mut cx).is_pending());
            // The first batches open the groups and size the buffers.
            for _ in 0..4 {
                take();
            }
            // In pairs: filtered first, it is every second batch that fills the joined one.
            for _ in 0..3 {
                assert_allocs!(expected, {
                    take();
                    take();
                });
            }
            let counted = plan.metrics().unwrap().sum_by_name(taken).unwrap();
            assert_eq!(counted.as_usize(), 4 + 3 * 2 * 2);
        }
    }
}
