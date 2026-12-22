//! Keeps every operator under a memory budget charged for the view columns' rows, not for the
//! buffers they point into.
//!
//! A string view keeps the buffer its bytes live in, and the pool charges a batch for every buffer
//! it references, which at a 128-row batch can be far more than the rows. A Parquet scan's batches
//! point into whole decoded pages; Arrow's `BatchCoalescer`, behind `RepartitionExec`, `FilterExec`
//! and the joins' output, copies into a buffer that doubles per batch to 1 MiB and stays there, so
//! 5 KB of addresses arrive in 1 MiB. A hash join's build side and a sort's input held thousands of
//! them and refused at 1.8 GB. Copying the rows out of such an output charges what they hold.
//!
//! Two operators charge inside themselves, where a copy at their output comes too late: a hash
//! repartition queues its coalesced batches against the pool, and a sort charges each run once per
//! batch it slices the run into, so a sort #40 ran in 18 MB as `Utf8` refused at 1 GiB as views.
//! They run over the same columns as `Utf8`, with views restored above them.
//!
//! A cross join charges each batch of its left side as it collects it, and an aggregate's output
//! reaches it as slices that each keep the whole of it: 130,000 groups were charged 885 MB (#51).
//! That side is copied to what its rows hold, primitives included, before it is charged.

use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, MutableArrayData, make_array};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, Result};
use datafusion_datasource::source::DataSourceExec;
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_expr::expressions::{CastExpr, Column};
use datafusion_physical_expr::{
    EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr,
};
use datafusion_physical_plan::aggregates::AggregateExec;
use datafusion_physical_plan::async_func::AsyncFuncExec;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PiecewiseMergeJoinExec, SortMergeJoinExec,
};
use datafusion_physical_plan::metrics::MetricsSet;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    replace_children_if_necessary,
};
use datafusion_session::PhysicalOptimizerRule;
use futures::StreamExt;

use super::opmetrics::{Meter, Probe};

#[derive(Debug)]
pub(super) struct CompactViewsExec {
    inner: Arc<dyn ExecutionPlan>,
    /// Every sliced column is copied too, not only the views.
    held: bool,
    meter: Meter,
}

impl DisplayAs for CompactViewsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl ExecutionPlan for CompactViewsExec {
    fn name(&self) -> &str {
        if self.held {
            "CompactHeldExec"
        } else {
            "CompactViewsExec"
        }
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.inner]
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
        Ok(Arc::new(Self {
            inner: children.pop().expect("one child"),
            held: self.held,
            meter: Meter::default(),
        }))
    }
    fn metrics(&self) -> Option<MetricsSet> {
        self.meter.snapshot()
    }
    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = self.inner.execute(partition, ctx)?;
        let schema = stream.schema();
        let held = self.held;
        let probe = self.meter.probe(partition);
        let compacted = stream.map(move |item| {
            item.and_then(|b| {
                probe.read(&b);
                let _t = probe.elapsed.timer();
                let out = compact(b, held, &probe)?;
                probe.put(&out);
                Ok(out)
            })
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, compacted)))
    }
}

/// A view column holding no more than twice the bytes its rows reference needs no copy: the pool
/// charges it at most twice what a copy would hold, and the copy costs a pass over every row. A
/// coalescer's 1 MiB buffer holding a few KB, and a batch that shares a page with the others, are
/// far over the bound and are copied.
fn already_compact(buffers: &[arrow::buffer::Buffer], used: usize) -> bool {
    let held: usize = buffers.iter().map(|b| b.capacity()).sum();
    held <= used.saturating_mul(2)
}

/// `c` with its non-inline bytes in buffers of their own, unless it already holds close to only them.
pub(super) fn gc_view(c: &ArrayRef) -> Option<ArrayRef> {
    match c.data_type() {
        DataType::Utf8View => {
            let v = c.as_string_view();
            Some(
                if already_compact(v.data_buffers(), v.total_buffer_bytes_used()) {
                    Arc::clone(c)
                } else {
                    Arc::new(v.gc())
                },
            )
        }
        DataType::BinaryView => {
            let v = c.as_binary_view();
            Some(
                if already_compact(v.data_buffers(), v.total_buffer_bytes_used()) {
                    Arc::clone(c)
                } else {
                    Arc::new(v.gc())
                },
            )
        }
        _ => None,
    }
}

/// Whether a view column's data buffers are not the ones `before` had, so `gc` copied them.
fn copied_views(before: &ArrayRef, after: &ArrayRef) -> bool {
    let first = |a: &ArrayRef| match a.data_type() {
        DataType::Utf8View => a
            .as_string_view()
            .data_buffers()
            .first()
            .map(|b| b.as_ptr()),
        _ => a
            .as_binary_view()
            .data_buffers()
            .first()
            .map(|b| b.as_ptr()),
    };
    first(after).is_some() && first(after) != first(before)
}

fn compact(batch: RecordBatch, held: bool, probe: &Probe) -> Result<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .map(|c| {
            let out = match gc_view(c) {
                Some(out) => out,
                None if held
                    && c.to_data().get_slice_memory_size()? < c.get_array_memory_size() =>
                {
                    let data = c.to_data();
                    let mut copy = MutableArrayData::new(vec![&data], false, c.len());
                    copy.try_extend(0, 0, c.len())?;
                    let out = make_array(copy.freeze());
                    probe.copied([out.as_ref()]);
                    return Ok(out);
                }
                None => return Ok(Arc::clone(c)),
            };
            if copied_views(c, &out) {
                probe.copied([out.as_ref()]);
            }
            Ok(out)
        })
        .collect::<Result<Vec<_>>>()?;
    rebuilt(&batch, batch.schema(), columns)
}

/// `columns` as `batch`'s rows. A batch with no columns, a cross join's left side under `count(*)`,
/// has only its row count to say how many it holds.
fn rebuilt(batch: &RecordBatch, schema: SchemaRef, columns: Vec<ArrayRef>) -> Result<RecordBatch> {
    let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema, columns, &rows).map_err(DataFusionError::from)
}

fn has_views(p: &Arc<dyn ExecutionPlan>) -> bool {
    p.schema()
        .fields()
        .iter()
        .any(|f| matches!(f.data_type(), DataType::Utf8View | DataType::BinaryView))
}

/// Whether `p` builds its output batches in a `BatchCoalescer`, or reads them out of whole pages.
fn bloats(p: &Arc<dyn ExecutionPlan>) -> bool {
    p.downcast_ref::<RepartitionExec>().is_some()
        || p.downcast_ref::<FilterExec>().is_some()
        || p.downcast_ref::<super::progressive::ProgressiveFilterExec>()
            .is_some()
        || p.downcast_ref::<HashJoinExec>().is_some()
        || p.downcast_ref::<NestedLoopJoinExec>().is_some()
        || p.downcast_ref::<SortMergeJoinExec>().is_some()
        || p.downcast_ref::<super::gracejoin::GraceHashJoinExec>()
            .is_some()
        || p.downcast_ref::<PiecewiseMergeJoinExec>().is_some()
        || p.downcast_ref::<AsyncFuncExec>().is_some()
        || p.downcast_ref::<super::heldinput::CoalesceExec>().is_some()
        || p.downcast_ref::<DataSourceExec>().is_some()
}

/// Casts each column whose type differs from `props`' schema to that type. Under a hash repartition
/// or a sort it turns views into offsets, and over one turns them back with the operator's own
/// properties, so the operator charges what its rows hold.
#[derive(Debug)]
struct CastViewsExec {
    inner: Arc<dyn ExecutionPlan>,
    props: Arc<PlanProperties>,
    meter: Meter,
}

impl DisplayAs for CastViewsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CastViewsExec")
    }
}

impl ExecutionPlan for CastViewsExec {
    fn name(&self) -> &str {
        "CastViewsExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.inner]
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
        Ok(Arc::new(Self {
            inner: children.pop().expect("one child"),
            props: Arc::clone(&self.props),
            meter: Meter::default(),
        }))
    }
    fn metrics(&self) -> Option<MetricsSet> {
        self.meter.snapshot()
    }
    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = self.inner.execute(partition, ctx)?;
        let schema = self.schema();
        let target = Arc::clone(&schema);
        let probe = self.meter.probe(partition);
        let cast = stream.map(move |item| {
            item.and_then(|batch| {
                probe.read(&batch);
                let _t = probe.elapsed.timer();
                let columns = batch
                    .columns()
                    .iter()
                    .zip(target.fields())
                    .map(|(c, f)| match c.data_type() == f.data_type() {
                        true => Ok(Arc::clone(c)),
                        false => {
                            let out = arrow::compute::cast(c, f.data_type())?;
                            probe.copied([out.as_ref()]);
                            Ok(out)
                        }
                    })
                    .collect::<std::result::Result<Vec<_>, arrow::error::ArrowError>>()?;
                let out = rebuilt(&batch, Arc::clone(&target), columns)?;
                probe.put(&out);
                Ok(out)
            })
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, cast)))
    }
}

/// Whether `p` charges view batches by buffers its own output shares between them: a hash
/// repartition's `BatchCoalescer` copies each partition's rows into a buffer that grows to 1 MiB and
/// queues it charged at that, and a sort slices each sorted run into batches that all keep the run.
/// Compacting the output comes too late for either, since the charge is made inside.
fn charges_inside(p: &Arc<dyn ExecutionPlan>) -> bool {
    if let Some(r) = p.downcast_ref::<RepartitionExec>() {
        return matches!(r.partitioning(), Partitioning::Hash(..)) && !r.preserve_order();
    }
    p.downcast_ref::<SortExec>().is_some()
}

/// `t` with its views, a list's or a struct's included, as offsets; `None` if it holds none. An
/// aggregate's list state is the nesting #40 found charged for buffers, and an ordered aggregate's
/// keeps its sort keys as a list of structs (#74).
fn offsets(t: &DataType) -> Option<DataType> {
    match t {
        DataType::Utf8View => Some(DataType::Utf8),
        DataType::BinaryView => Some(DataType::Binary),
        DataType::List(f) => offsets(f.data_type())
            .map(|t| DataType::List(Arc::new(f.as_ref().clone().with_data_type(t)))),
        DataType::Struct(fs) if fs.iter().any(|f| offsets(f.data_type()).is_some()) => {
            Some(DataType::Struct(
                fs.iter()
                    .map(|f| match offsets(f.data_type()) {
                        Some(t) => Arc::new(f.as_ref().clone().with_data_type(t)),
                        None => Arc::clone(f),
                    })
                    .collect(),
            ))
        }
        _ => None,
    }
}

fn holds_views(p: &Arc<dyn ExecutionPlan>) -> bool {
    p.schema()
        .fields()
        .iter()
        .any(|f| offsets(f.data_type()).is_some())
}

/// `p` over its child cast to offsets, cast back to views above it.
///
/// The cast copies exactly the rows, as a compaction does, so a [`CompactViewsExec`] under it (through
/// projections and a scan's cancel check) would only be copied a second time and is dropped.
fn over_offsets(p: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let child = match strip(p.children()[0])? {
        Some(bare) => bare,
        None => Arc::clone(p.children()[0]),
    };
    let fields: Vec<_> = child
        .schema()
        .fields()
        .iter()
        .map(|f| match offsets(f.data_type()) {
            Some(t) => Arc::new(f.as_ref().clone().with_data_type(t)),
            None => Arc::clone(f),
        })
        .collect();
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        child.schema().metadata().clone(),
    ));
    let props = child
        .properties()
        .as_ref()
        .clone()
        .with_eq_properties(EquivalenceProperties::new(schema));
    let offsets = Arc::new(CastViewsExec {
        inner: child,
        props: Arc::new(props),
        meter: Meter::default(),
    });
    let views = Arc::clone(p.properties());
    Ok(Arc::new(CastViewsExec {
        inner: with_keys_as_planned(p, offsets)?,
        props: views,
        meter: Meter::default(),
    }))
}

/// Runs every operator that [`charges_inside`] over offsets, puts [`CompactViewsExec`] over every
/// other operator that [`bloats`] and emits view columns, and compacts a cross join's left side.
#[derive(Debug)]
pub(super) struct CompactViews;

impl PhysicalOptimizerRule for CompactViews {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let compacted = plan.transform_up(|p| {
            if let Some(j) = p.downcast_ref::<CrossJoinExec>() {
                let left = Arc::new(CompactViewsExec {
                    inner: Arc::clone(j.left()),
                    held: true,
                    meter: Meter::default(),
                });
                let right = Arc::clone(j.right());
                return replace_children_if_necessary(p, vec![left, right]).map(Transformed::yes);
            }
            if charges_inside(&p) && holds_views(p.children()[0]) {
                return over_offsets(p).map(Transformed::yes);
            }
            if !bloats(&p) || !has_views(&p) {
                return Ok(Transformed::no(p));
            }
            Ok(Transformed::yes(Arc::new(CompactViewsExec {
                inner: p,
                held: false,
                meter: Meter::default(),
            }) as Arc<dyn ExecutionPlan>))
        })?;
        // Over what is compacted, drop the compaction an operator that keeps nothing of its input
        // would only have copied.
        compacted
            .data
            .transform_up(|p| strip_children(p).map(Transformed::yes))
            .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "compact_views"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Whether `p` finishes with each input batch before it asks for the next, so that the buffers the
/// batch points into are not held, or charged, beyond it. A filter's output is compacted above it
/// when it holds views, and an aggregate copies its group keys and the values its accumulators keep;
/// an array aggregate, an ordered one and any function not listed keep the input arrays or the rows'
/// order, so they stay as they were.
fn streams_input(p: &Arc<dyn ExecutionPlan>) -> bool {
    if p.downcast_ref::<FilterExec>().is_some()
        || p.downcast_ref::<super::progressive::ProgressiveFilterExec>()
            .is_some()
    {
        return true;
    }
    let Some(a) = p.downcast_ref::<AggregateExec>() else {
        return false;
    };
    a.aggr_expr().iter().all(|f| {
        f.order_bys().is_empty()
            && matches!(
                f.fun().name(),
                "count" | "sum" | "avg" | "min" | "max" | "checked_sum" | "checked_avg"
            )
    })
}

/// `child` without the [`CompactViewsExec`] over it, looking through projections and a scan's cancel
/// check, which hand their input's buffers on unchanged.
fn strip(child: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(c) = child.downcast_ref::<CompactViewsExec>() {
        return Ok((!c.held).then(|| Arc::clone(&c.inner)));
    }
    // A segment scan is `CancelExec` over the scan, and the compaction went between them.
    if child.downcast_ref::<ProjectionExec>().is_some()
        || child.downcast_ref::<super::cancel::CancelExec>().is_some()
    {
        let Some(inner) = strip(child.children()[0])? else {
            return Ok(None);
        };
        return replace_children_if_necessary(Arc::clone(child), vec![inner]).map(Some);
    }
    Ok(None)
}

fn strip_children(p: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    if !streams_input(&p) {
        return Ok(p);
    }
    let children: Vec<_> = p.children().into_iter().map(strip).collect::<Result<_>>()?;
    if children.iter().all(Option::is_none) {
        return Ok(p);
    }
    let new = p
        .children()
        .into_iter()
        .zip(children)
        .map(|(old, new)| new.unwrap_or_else(|| Arc::clone(old)))
        .collect();
    replace_children_if_necessary(p, new)
}

/// `e` over its input cast to offsets, with each view column it reads inside a function cast back to
/// the type `e` was planned for. A bare column key reads offsets as they are.
fn as_planned(
    e: &Arc<dyn PhysicalExpr>,
    planned: &Schema,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    if e.downcast_ref::<Column>().is_some() {
        return Ok(Transformed::no(Arc::clone(e)));
    }
    views_as_planned(e, planned)
}

/// `e` with every view column it reads, itself included, cast back to the type it was planned for.
fn views_as_planned(
    e: &Arc<dyn PhysicalExpr>,
    planned: &Schema,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    Arc::clone(e).transform_up(|n| {
        let Some(c) = n.downcast_ref::<Column>() else {
            return Ok(Transformed::no(n));
        };
        let t = planned.field(c.index()).data_type();
        match offsets(t) {
            Some(_) => Ok(Transformed::yes(
                Arc::new(CastExpr::new(n, t.clone(), None)) as Arc<dyn PhysicalExpr>,
            )),
            None => Ok(Transformed::no(n)),
        }
    })
}

/// `p` over `child`, its keys rebuilt by [`as_planned`] against the schema they were planned for.
fn with_keys_as_planned(
    p: Arc<dyn ExecutionPlan>,
    child: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let planned = p.children()[0].schema();
    if let Some(s) = p.downcast_ref::<SortExec>() {
        let keys = s
            .expr()
            .iter()
            .map(|k| {
                Ok(as_planned(&k.expr, &planned)?
                    .update_data(|e| PhysicalSortExpr::new(e, k.options)))
            })
            .collect::<Result<Vec<_>>>()?;
        let bare_view = s.expr().iter().any(|k| {
            k.expr
                .downcast_ref::<Column>()
                .is_some_and(|c| offsets(planned.field(c.index()).data_type()).is_some())
        });
        if bare_view || keys.iter().any(|k| k.transformed) {
            // A fresh top-k filter: the scan's copy of the old one holds views where this sort's
            // thresholds are offsets, and Arrow will not compare the two. That copy stays `true`.
            let ordering =
                LexOrdering::new(keys.into_iter().map(|k| k.data)).expect("a sort has keys");
            let sort = SortExec::new(ordering, child)
                .with_preserve_partitioning(s.preserve_partitioning())
                .with_fetch(s.fetch());
            return Ok(Arc::new(sort));
        }
    }
    if let Some(r) = p.downcast_ref::<RepartitionExec>()
        && let Partitioning::Hash(keys, n) = r.partitioning()
    {
        // A bare key is hashed as its view too: Arrow hashes a view and its offsets differently, and
        // a partitioned join's other side may hash the same key as a view.
        let keys = keys
            .iter()
            .map(|k| views_as_planned(k, &planned))
            .collect::<Result<Vec<_>>>()?;
        if keys.iter().any(|k| k.transformed) {
            let keys = keys.into_iter().map(|k| k.data).collect();
            return Ok(Arc::new(RepartitionExec::try_new(
                child,
                Partitioning::Hash(keys, *n),
            )?));
        }
    }
    replace_children_if_necessary(p, vec![child])
}

#[cfg(test)]
mod tests {
    use arrow::array::StringViewArray;

    use super::*;

    #[test]
    fn a_view_column_is_copied_only_when_its_buffers_hold_over_twice_its_rows() {
        let long = |i: usize| format!("{i:040}");
        let all: Vec<String> = (0..1000).map(long).collect();
        let full = StringViewArray::from_iter_values(all.iter());
        let full: ArrayRef = Arc::new(full);
        let same = gc_view(&full).unwrap();
        assert_eq!(
            same.to_data().buffers()[1].as_ptr(),
            full.to_data().buffers()[1].as_ptr()
        );

        // Ten rows of a thousand keep the thousand's buffers.
        let few: ArrayRef = Arc::new(full.as_string_view().slice(0, 10));
        let copied = gc_view(&few).unwrap();
        assert_ne!(
            copied.as_string_view().data_buffers()[0].as_ptr(),
            few.as_string_view().data_buffers()[0].as_ptr()
        );
        assert!(copied.as_string_view().data_buffers()[0].capacity() < 1000);
        assert!(
            gc_view(&(Arc::new(arrow::array::Int32Array::from(vec![1])) as ArrayRef)).is_none()
        );
    }
}
