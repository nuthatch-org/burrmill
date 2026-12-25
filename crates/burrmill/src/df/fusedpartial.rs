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

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, StringViewBuilder};
use arrow::compute::{BatchCoalescer, filter, prep_null_mask_filter};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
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
        let stream = FusedStream {
            input,
            values: Grouper::new(&shape.key_schema)?,
            shape: Arc::clone(&shape),
            accs,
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

/// How one- or two-byte ASCII string keys are interned by value instead of by hash.
///
/// TPC-H Q1 groups 59M rows by two single-byte strings that take four distinct pairs. The
/// generic [`GroupValues`] path hashes and compares a string view per row for every group; here a
/// byte (or byte pair) indexes a table directly, with empty and NULL as two more slots. Any key
/// that is not one ASCII byte goes through a hash map keyed by its length-prefixed bytes, so the
/// answer is the same whatever the keys are. Ids are one past the group's index: group 0 is the
/// sink for rows a selection dropped, and `emit` writes the groups in id order.
const SHORT_SLOTS: usize = 130;
const SHORT_EMPTY: usize = 128;
const SHORT_NULL: usize = 129;
const SHORT_SLOW: usize = usize::MAX;

fn short_slot(view: u128) -> usize {
    match view as u32 {
        0 => SHORT_EMPTY,
        1 => {
            let b = ((view >> 32) & 0xFF) as usize;
            if b < 128 { b } else { SHORT_SLOW }
        }
        _ => SHORT_SLOW,
    }
}

fn slot_value(slot: usize) -> Option<Vec<u8>> {
    match slot {
        SHORT_NULL => None,
        SHORT_EMPTY => Some(Vec::new()),
        b => Some(vec![b as u8]),
    }
}

enum Grouper {
    Generic(Box<dyn GroupValues>),
    Short(ShortGroups),
}

impl Grouper {
    fn new(schema: &SchemaRef) -> Result<Self> {
        let fields = schema.fields();
        if (fields.len() == 1 || fields.len() == 2)
            && fields.iter().all(|f| *f.data_type() == DataType::Utf8View)
        {
            return Ok(Self::Short(ShortGroups::new(fields.len())));
        }
        Ok(Self::Generic(new_group_values(
            Arc::clone(schema),
            &GroupOrdering::None,
        )?))
    }

    /// Fills `ids` with group ids one past the group index (group 0 is the dropped-row sink).
    fn intern(&mut self, cols: &[ArrayRef], ids: &mut Vec<usize>) -> Result<()> {
        match self {
            Self::Generic(g) => {
                g.intern(cols, ids)?;
                for id in ids.iter_mut() {
                    *id += 1;
                }
                Ok(())
            }
            Self::Short(s) => s.intern(cols, ids),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Generic(g) => g.len(),
            Self::Short(s) => s.len,
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::Generic(g) => g.is_empty(),
            Self::Short(s) => s.len == 0,
        }
    }

    fn size(&self) -> usize {
        match self {
            Self::Generic(g) => g.size(),
            Self::Short(s) => s.size(),
        }
    }

    fn emit_all(&mut self) -> Result<Vec<ArrayRef>> {
        match self {
            Self::Generic(g) => g.emit(EmitTo::All),
            Self::Short(s) => s.emit_all(),
        }
    }

    fn clear_shrink(&mut self, num_rows: usize) {
        match self {
            Self::Generic(g) => g.clear_shrink(num_rows),
            Self::Short(s) => s.clear_shrink(),
        }
    }
}

struct ShortGroups {
    arity: usize,
    /// Slot combination to group id (one past its index), `u32::MAX` where empty.
    codes: Vec<u32>,
    /// Per column, then per group: the key's bytes, or `None` for NULL.
    keys: Vec<Vec<Option<Vec<u8>>>>,
    /// Length-prefixed bytes per column for any key outside the short table.
    long: HashMap<Vec<u8>, u32>,
    scratch: Vec<u8>,
    len: usize,
    bytes: usize,
    long_bytes: usize,
}

impl ShortGroups {
    fn new(arity: usize) -> Self {
        let codes = if arity == 1 {
            SHORT_SLOTS
        } else {
            SHORT_SLOTS * SHORT_SLOTS
        };
        Self {
            arity,
            codes: vec![u32::MAX; codes],
            keys: (0..arity).map(|_| Vec::new()).collect(),
            long: HashMap::new(),
            scratch: Vec::new(),
            len: 0,
            bytes: 0,
            long_bytes: 0,
        }
    }

    fn push_group(&mut self, vals: Vec<Option<Vec<u8>>>) -> u32 {
        let id = self.len as u32 + 1;
        for (col, v) in self.keys.iter_mut().zip(vals) {
            if let Some(b) = &v {
                self.bytes += b.capacity();
            }
            col.push(v);
        }
        self.len += 1;
        id
    }

    fn new_code(&mut self, code: usize) -> u32 {
        let vals = if self.arity == 1 {
            vec![slot_value(code)]
        } else {
            vec![
                slot_value(code / SHORT_SLOTS),
                slot_value(code % SHORT_SLOTS),
            ]
        };
        let id = self.push_group(vals);
        self.codes[code] = id;
        id
    }

    fn long_id(&mut self, cols: &[ArrayRef], row: usize) -> Result<u32> {
        let mut vals = Vec::with_capacity(self.arity);
        self.scratch.clear();
        for a in cols {
            let arr = a.as_string_view();
            if arr.is_null(row) {
                self.scratch.extend_from_slice(&u32::MAX.to_le_bytes());
                vals.push(None);
            } else {
                let b = arr.value(row).as_bytes();
                let len = u32::try_from(b.len()).map_err(|_| {
                    DataFusionError::Execution("a group key is past u32 bytes".into())
                })?;
                self.scratch.extend_from_slice(&len.to_le_bytes());
                self.scratch.extend_from_slice(b);
                vals.push(Some(b.to_vec()));
            }
        }
        if let Some(&id) = self.long.get(self.scratch.as_slice()) {
            return Ok(id);
        }
        let id = self.push_group(vals);
        self.long_bytes += self.scratch.len() + 24;
        self.long.insert(self.scratch.clone(), id);
        Ok(id)
    }

    fn intern(&mut self, cols: &[ArrayRef], ids: &mut Vec<usize>) -> Result<()> {
        let rows = cols[0].len();
        ids.clear();
        ids.resize(rows, 0);
        if self.arity == 1 {
            let a0 = cols[0].as_string_view();
            let v0 = a0.views();
            let n0 = a0.nulls().filter(|n| n.null_count() > 0);
            for (i, (&x, out)) in v0.iter().zip(ids.iter_mut()).enumerate() {
                let c0 = match n0 {
                    Some(n) if !n.is_valid(i) => SHORT_NULL,
                    _ => short_slot(x),
                };
                *out = if c0 != SHORT_SLOW {
                    let id = self.codes[c0];
                    if id == u32::MAX {
                        self.new_code(c0)
                    } else {
                        id
                    }
                } else {
                    self.long_id(cols, i)?
                } as usize;
            }
        } else {
            let a0 = cols[0].as_string_view();
            let a1 = cols[1].as_string_view();
            let (v0, v1) = (a0.views(), a1.views());
            let n0 = a0.nulls().filter(|n| n.null_count() > 0);
            let n1 = a1.nulls().filter(|n| n.null_count() > 0);
            if n0.is_none() && n1.is_none() {
                for (i, ((&x, &y), out)) in v0.iter().zip(v1.iter()).zip(ids.iter_mut()).enumerate()
                {
                    let c0 = short_slot(x);
                    let c1 = short_slot(y);
                    *out = if c0 != SHORT_SLOW && c1 != SHORT_SLOW {
                        let code = c0 * SHORT_SLOTS + c1;
                        let id = self.codes[code];
                        if id == u32::MAX {
                            self.new_code(code)
                        } else {
                            id
                        }
                    } else {
                        self.long_id(cols, i)?
                    } as usize;
                }
            } else {
                for (i, out) in ids.iter_mut().enumerate() {
                    let c0 = match n0 {
                        Some(n) if !n.is_valid(i) => SHORT_NULL,
                        _ => short_slot(v0[i]),
                    };
                    let c1 = match n1 {
                        Some(n) if !n.is_valid(i) => SHORT_NULL,
                        _ => short_slot(v1[i]),
                    };
                    *out = if c0 != SHORT_SLOW && c1 != SHORT_SLOW {
                        let code = c0 * SHORT_SLOTS + c1;
                        let id = self.codes[code];
                        if id == u32::MAX {
                            self.new_code(code)
                        } else {
                            id
                        }
                    } else {
                        self.long_id(cols, i)?
                    } as usize;
                }
            }
        }
        Ok(())
    }

    fn emit_all(&mut self) -> Result<Vec<ArrayRef>> {
        let mut out = Vec::with_capacity(self.keys.len());
        for col in &self.keys {
            let mut b = StringViewBuilder::with_capacity(col.len());
            for v in col {
                match v {
                    None => b.append_null(),
                    Some(bytes) => {
                        let s = std::str::from_utf8(bytes).map_err(|e| {
                            DataFusionError::Execution(format!("group key is not UTF-8: {e}"))
                        })?;
                        b.append_value(s);
                    }
                }
            }
            out.push(Arc::new(b.finish()) as ArrayRef);
        }
        Ok(out)
    }

    fn clear_shrink(&mut self) {
        self.len = 0;
        self.bytes = 0;
        self.long_bytes = 0;
        for c in &mut self.keys {
            c.clear();
            c.shrink_to_fit();
        }
        self.long.clear();
        self.long.shrink_to_fit();
        self.scratch.clear();
        self.scratch.shrink_to_fit();
        self.codes.fill(u32::MAX);
    }

    fn size(&self) -> usize {
        self.codes.capacity() * std::mem::size_of::<u32>()
            + self
                .keys
                .iter()
                .map(|c| c.capacity() * std::mem::size_of::<Option<Vec<u8>>>())
                .sum::<usize>()
            + self.bytes
            + self.long.capacity() * (std::mem::size_of::<Vec<u8>>() + 8)
            + self.long_bytes
            + self.scratch.capacity()
    }
}

struct FusedStream {
    input: SendableRecordBatchStream,
    shape: Arc<Shape>,
    values: Grouper,
    accs: Vec<Box<dyn GroupsAccumulator>>,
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
        for (acc, (arg, f)) in self.accs.iter_mut().zip(e.args.iter().zip(&e.filters)) {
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
        let mut columns = self.values.emit_all()?;
        for acc in &mut self.accs {
            // Past group 0, the dropped rows'.
            for state in acc.state(EmitTo::All)? {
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
    use super::*;
    use arrow::array::StringViewArray;

    fn emitted(a: &ArrayRef) -> Vec<Option<String>> {
        let v = a.as_string_view();
        (0..v.len())
            .map(|i| (!v.is_null(i)).then(|| v.value(i).to_string()))
            .collect()
    }

    #[test]
    fn short_string_keys_intern_by_value_and_emit_in_first_seen_order() {
        let cols: Vec<ArrayRef> = vec![
            Arc::new(StringViewArray::from(vec![
                Some("A"),
                Some("B"),
                Some("A"),
                Some("Z"),
                Some("B"),
            ])) as ArrayRef,
            Arc::new(StringViewArray::from(vec![
                Some("F"),
                Some("F"),
                Some("O"),
                Some("O"),
                Some("F"),
            ])),
        ];
        let mut g = ShortGroups::new(2);
        let mut ids = Vec::new();
        g.intern(&cols, &mut ids).unwrap();
        assert_eq!(ids, vec![1, 2, 3, 4, 2]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8View, true),
            Field::new("b", DataType::Utf8View, true),
        ]));
        let mut generic = new_group_values(schema, &GroupOrdering::None).unwrap();
        let mut want = Vec::new();
        generic.intern(&cols, &mut want).unwrap();
        assert_eq!(ids.iter().map(|&i| i - 1).collect::<Vec<_>>(), want);
        let out = g.emit_all().unwrap();
        let want_cols = generic.emit(EmitTo::All).unwrap();
        for (a, b) in out.iter().zip(&want_cols) {
            assert_eq!(emitted(a), emitted(b));
        }
        assert_eq!(out[0].as_string_view().value(0), "A");
        assert_eq!(out[0].as_string_view().value(3), "Z");
        // Reused after an emit: the slots and table are cleared, not the answer.
        g.clear_shrink();
        ids.clear();
        let one: Vec<ArrayRef> = vec![Arc::clone(&cols[0])];
        g.intern(&one, &mut ids).unwrap();
        assert_eq!(ids, vec![1, 2, 1, 3, 2]);
    }

    #[test]
    fn short_string_keys_distinguish_null_empty_unicode_and_long_keys() {
        let long = "a long string over 12 bytes";
        let cols: Vec<ArrayRef> = vec![
            Arc::new(StringViewArray::from(vec![
                Some("A"),
                Some(""),
                None,
                Some("é"),
                Some(long),
                None,
                Some("A"),
            ])) as ArrayRef,
            Arc::new(StringViewArray::from(vec![
                Some("F"),
                Some("F"),
                None,
                Some("F"),
                Some("F"),
                Some("O"),
                Some("F"),
            ])),
        ];
        let mut g = ShortGroups::new(2);
        let mut ids = Vec::new();
        g.intern(&cols, &mut ids).unwrap();
        assert_eq!(ids, vec![1, 2, 3, 4, 5, 6, 1]);
        let out = g.emit_all().unwrap();
        assert_eq!(
            emitted(&out[0]),
            vec![
                Some("A".into()),
                Some(String::new()),
                None,
                Some("é".into()),
                Some(long.into()),
                None,
                Some("A".into()),
            ]
        );
        assert_eq!(
            emitted(&out[1]),
            vec![
                Some("F".into()),
                Some("F".into()),
                None,
                Some("F".into()),
                Some("F".into()),
                Some("O".into()),
                Some("F".into()),
            ]
        );
    }

    #[test]
    fn one_column_short_keys_emit_and_reset() {
        let cols: Vec<ArrayRef> = vec![Arc::new(StringViewArray::from(vec![
            Some("A"),
            Some("B"),
            Some("A"),
            None,
            Some(""),
        ])) as ArrayRef];
        let mut g = ShortGroups::new(1);
        let mut ids = Vec::new();
        g.intern(&cols, &mut ids).unwrap();
        assert_eq!(ids, vec![1, 2, 1, 3, 4]);
        assert_eq!(
            emitted(&g.emit_all().unwrap()[0]),
            vec![
                Some("A".into()),
                Some("B".into()),
                None,
                Some(String::new()),
            ]
        );
    }

    #[test]
    fn the_grouper_picks_short_only_for_short_string_keys() {
        let schema = |t: DataType| Arc::new(Schema::new(vec![Field::new("k", t, true)]));
        assert!(matches!(
            Grouper::new(&schema(DataType::Utf8View)).unwrap(),
            Grouper::Short(_)
        ));
        assert!(matches!(
            Grouper::new(&schema(DataType::Int64)).unwrap(),
            Grouper::Generic(_)
        ));
    }
}
