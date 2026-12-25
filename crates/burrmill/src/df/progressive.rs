//! `ProgressiveFilters`: a filter evaluates its conjuncts one at a time, cheap and selective
//! first, and does not evaluate a later one on a row an earlier one already rejected.
//!
//! `FilterExec` builds one boolean for the whole `AND` and only then drops rows. DataFusion
//! short-circuits the right child of an `AND` when the left is entirely false, or, with no nulls,
//! when at most a fifth of it is true. A left child that keeps more than that is evaluated in
//! full, and so is everything nested under it. TPC-H Q6 is five range comparisons over
//! `lineitem`; the selective ones sit to the right of comparisons that keep most rows, so the
//! filter still touches every conjunct on every row.
//!
//! The predicate is split into conjuncts, and an `OR` into branches of conjuncts. Each
//! conjunct is ordered by its cost divided by the share of rows it drops, the same ranking
//! System R used, starting from the guess [`super::buildside::kept`] makes and then from the
//! share observed on the rows that reached it. An `OR` branch is ordered by its cost divided
//! by the share it keeps, so a branch that matches is done before the others run. After each
//! conjunct the next one is evaluated on every remaining row, through a selection of only the
//! columns it reads, or on a batch shrunk to the survivors, whichever of those costs less for
//! that batch.
//!
//! A conjunct that can fail, or a volatile one, is not reordered and not skipped. DataFusion's
//! own short-circuit decides whether such a conjunct runs, and that decision depends on nulls
//! and on the share of trues in the batch: evaluating it on fewer rows would hide an error, and
//! on more rows would raise one the original filter would not. A predicate that holds one is
//! left as a `FilterExec`. So is a conjunction of two comparisons: the first of a date range
//! keeps about half the rows, and copying that half so the second comparison can skip the rest
//! costs more than the comparison. Nulls do not change which rows a safe conjunction keeps: a
//! row is kept when every conjunct is true, and a null conjunct is not true.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use arrow::array::{Array, BooleanArray};
use arrow::buffer::BooleanBuffer;
use arrow::compute::filter_record_batch;
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion_common::cast::as_boolean_array;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, Result};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::ColumnarValue;
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, DynamicFilterPhysicalExpr, InListExpr, LikeExpr, Literal,
    NegativeExpr, TryCastExpr,
};
use datafusion_physical_expr::utils::{collect_columns, reassign_expr_columns, split_conjunction};
use datafusion_physical_plan::coalesce::{LimitedBatchCoalescer, PushBatchStatus};
use datafusion_physical_plan::execution_plan::CardinalityEffect;
use datafusion_physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, RecordBatchStream,
};
use datafusion_session::PhysicalOptimizerRule;
use futures::StreamExt;

/// Rows assumed before any batch, so the first batch still has an order and one batch can
/// overturn it.
const PRIOR: u64 = 64;

/// Functions whose evaluation can fail on a value of the rows. A function not listed here is
/// taken not to fail: a comparison, a string function, `abs`. One that does fail and is missing
/// from this list would be reordered, so a new fallible function has to be added here.
const FALLIBLE: &[&str] = &[
    "checked_add",
    "checked_sub",
    "checked_mul",
    "checked_rem",
    "checked_neg",
    "checked_shl",
    "checked_shr",
    "burrmill_intdiv",
    "div",
    "strict_cast",
    "burrmill_date",
    "burrmill_time",
    "burrmill_timestamp",
    "burrmill_days_date",
    "burrmill_text_to_int",
    "burrmill_text_to_decimal",
    "arrow_cast",
    "to_timestamp",
    "to_timestamp_seconds",
    "to_timestamp_millis",
    "to_timestamp_micros",
    "to_timestamp_nanos",
    "to_date",
    "date_trunc",
    "power",
    "log",
    "ln",
    "log2",
    "log10",
    "regexp_match",
    "regexp_like",
    "regexp_replace",
];

#[derive(Clone)]
struct Conj {
    expr: Arc<dyn PhysicalExpr>,
    /// `expr` with its columns renumbered onto [`Self::columns`].
    subset: Arc<dyn PhysicalExpr>,
    columns: Vec<usize>,
    used_weight: usize,
    cost: u32,
    seen: u64,
    kept: u64,
}

#[derive(Clone)]
struct Branch {
    conjuncts: Vec<Conj>,
    cost: u32,
    seen: u64,
    kept: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    /// Evaluate on every row of the current batch.
    Full,
    /// Evaluate on the surviving rows, copying only the columns this conjunct reads.
    Select,
    /// Copy the surviving rows into a smaller batch and evaluate there.
    Shrink,
}

/// Lower is earlier: the cost of one dropped row. A conjunct that drops nothing sorts last.
fn rank_and(cost: u32, seen: u64, kept: u64) -> u128 {
    let seen = seen.max(1);
    let dropped = seen.saturating_sub(kept.min(seen));
    if dropped == 0 {
        return u128::MAX;
    }
    u128::from(cost.max(1)) * u128::from(seen) / u128::from(dropped)
}

/// Lower is earlier: the cost of one row an `OR` branch keeps. A branch that keeps nothing sorts
/// last, so the branches that match run first and the others are not evaluated for those rows.
fn rank_or(cost: u32, seen: u64, kept: u64) -> u128 {
    let seen = seen.max(1);
    let kept = kept.min(seen);
    if kept == 0 {
        return u128::MAX;
    }
    u128::from(cost.max(1)) * u128::from(seen) / u128::from(kept)
}

fn prior_counts(sel: f64) -> (u64, u64) {
    let sel = sel.clamp(0.0, 1.0);
    let kept = (sel * PRIOR as f64).round() as u64;
    (PRIOR, kept.min(PRIOR))
}

fn step(
    live: usize,
    rows: usize,
    all_weight: usize,
    used_weight: usize,
    cost: u32,
    remain: u32,
) -> Step {
    if live == 0 || live >= rows || used_weight == 0 {
        return Step::Full;
    }
    let dead = rows - live;
    let cost = cost as usize;
    let remain = remain as usize;
    let full = cost.saturating_mul(rows);
    let select = used_weight
        .saturating_mul(live)
        .saturating_add(cost.saturating_mul(live));
    // Shrinking copies every column once. The conjuncts still to come then run on the survivors,
    // which is `remain * dead` rows they do not touch.
    let shrink = all_weight
        .saturating_mul(live)
        .saturating_add(cost.saturating_mul(live));
    let shrink_net = shrink.saturating_sub(remain.saturating_mul(dead));
    if shrink_net <= select && shrink_net <= full {
        Step::Shrink
    } else if select < full {
        Step::Select
    } else {
        Step::Full
    }
}

fn type_weight(t: &DataType) -> usize {
    match t {
        DataType::Boolean | DataType::Null => 1,
        t if t.is_primitive() => 1,
        DataType::Utf8View | DataType::BinaryView => 2,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => 8,
        _ => 4,
    }
}

fn weight(schema: &Schema, columns: &[usize]) -> usize {
    columns
        .iter()
        .map(|&i| type_weight(schema.field(i).data_type()))
        .sum()
}

fn node_cost(e: &Arc<dyn PhysicalExpr>) -> u32 {
    let e = e.as_ref();
    if e.downcast_ref::<Column>().is_some() {
        return 1;
    }
    if e.downcast_ref::<Literal>().is_some() {
        return 0;
    }
    if e.downcast_ref::<LikeExpr>().is_some() {
        return 8;
    }
    if let Some(i) = e.downcast_ref::<InListExpr>() {
        return 2 + i.list().len() as u32;
    }
    if e.downcast_ref::<DynamicFilterPhysicalExpr>().is_some() {
        return 4;
    }
    if let Some(f) = e.downcast_ref::<ScalarFunctionExpr>() {
        return if f.name().contains("regexp") { 12 } else { 3 };
    }
    if e.downcast_ref::<CastExpr>().is_some() || e.downcast_ref::<TryCastExpr>().is_some() {
        return 2;
    }
    if e.downcast_ref::<BinaryExpr>().is_some() {
        return 1;
    }
    1
}

fn cost_of(expr: &Arc<dyn PhysicalExpr>) -> u32 {
    let mut cost = 0u32;
    let _ = expr.apply(|e| {
        cost = cost.saturating_add(node_cost(e));
        Ok(TreeNodeRecursion::Continue)
    });
    cost.max(1)
}

fn exact_numeric(t: &DataType) -> bool {
    t.is_integer()
        || matches!(
            t,
            DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
        )
}

/// A cast that keeps every value of `from`. Anything else, a parse or a narrowing, can fail.
fn cast_cannot_fail(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return true;
    }
    let bits = |t: &DataType| match t {
        DataType::Int8 | DataType::UInt8 => 8,
        DataType::Int16 | DataType::UInt16 => 16,
        DataType::Int32 | DataType::UInt32 => 32,
        DataType::Int64 | DataType::UInt64 => 64,
        _ => 0,
    };
    let signed = |t: &DataType| {
        matches!(
            t,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        )
    };
    let unit_rank = |u: arrow::datatypes::TimeUnit| match u {
        arrow::datatypes::TimeUnit::Second => 0,
        arrow::datatypes::TimeUnit::Millisecond => 1,
        arrow::datatypes::TimeUnit::Microsecond => 2,
        arrow::datatypes::TimeUnit::Nanosecond => 3,
    };
    match (from, to) {
        (_, DataType::Float64) if from.is_integer() || *from == DataType::Float32 => true,
        (_, DataType::Float32) if from.is_integer() => true,
        (_, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
            if from.is_integer() || from.is_floating() || *from == DataType::Boolean =>
        {
            true
        }
        // A date is a day number; every one of them is a timestamp.
        (DataType::Date32 | DataType::Date64, DataType::Timestamp(_, _)) => true,
        (DataType::Date32, DataType::Date64) => true,
        (DataType::Timestamp(a, _), DataType::Timestamp(b, _)) => unit_rank(*a) <= unit_rank(*b),
        (DataType::Time32(a), DataType::Time64(b)) => unit_rank(*a) <= unit_rank(*b),
        _ if from.is_integer() && to.is_integer() => match (signed(from), signed(to)) {
            (true, true) | (false, false) => bits(to) >= bits(from),
            (false, true) => bits(to) > bits(from),
            (true, false) => false,
        },
        _ => false,
    }
}

fn node_can_fail(e: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    if e.is_volatile_node() {
        return true;
    }
    if let Some(c) = e.as_ref().downcast_ref::<CastExpr>() {
        if c.cast_options().safe {
            return false;
        }
        let Ok(from) = c.expr().data_type(schema) else {
            return true;
        };
        return !cast_cannot_fail(&from, c.cast_type());
    }
    if let Some(b) = e.as_ref().downcast_ref::<BinaryExpr>() {
        return match b.op() {
            Operator::Divide | Operator::Modulo => true,
            Operator::Plus | Operator::Minus | Operator::Multiply => {
                let side = |x: &Arc<dyn PhysicalExpr>| {
                    x.data_type(schema).is_ok_and(|t| exact_numeric(&t))
                };
                side(b.left()) || side(b.right())
            }
            _ => false,
        };
    }
    if e.as_ref().downcast_ref::<NegativeExpr>().is_some() {
        return e.data_type(schema).is_ok_and(|t| exact_numeric(&t));
    }
    if let Some(f) = e.as_ref().downcast_ref::<ScalarFunctionExpr>() {
        return FALLIBLE.contains(&f.name());
    }
    false
}

/// Whether evaluating `expr` can fail, or can return a different value the next time.
fn unsafe_expr(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    let mut bad = false;
    let _ = expr.apply(|e| {
        if node_can_fail(e, schema) {
            bad = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    });
    bad
}

fn has_dynamic(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let mut found = false;
    let _ = expr.apply(|e| {
        if e.as_ref().is::<DynamicFilterPhysicalExpr>() {
            found = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    });
    found
}

fn selectivity_prior(expr: &Arc<dyn PhysicalExpr>) -> f64 {
    if has_dynamic(expr) {
        return 0.1;
    }
    super::buildside::kept(expr).clamp(0.0, 1.0)
}

fn names_unique(schema: &Schema, columns: &[usize]) -> bool {
    let mut seen = std::collections::HashSet::new();
    columns.iter().all(|&i| seen.insert(schema.field(i).name()))
}

fn make_conj(expr: Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<Conj> {
    let mut columns: Vec<usize> = collect_columns(&expr)
        .into_iter()
        .map(|c| c.index())
        .collect();
    columns.sort_unstable();
    columns.dedup();
    let (subset, columns, used_weight) = if columns.is_empty() {
        // A literal reads no column. Evaluating it copies nothing.
        (Arc::clone(&expr), Vec::new(), 0)
    } else if !names_unique(schema, &columns) {
        let all: Vec<usize> = (0..schema.fields().len()).collect();
        let w = weight(schema, &all);
        (Arc::clone(&expr), all, w)
    } else {
        let fields: Vec<_> = columns.iter().map(|&i| schema.field(i).clone()).collect();
        let subschema = Schema::new(fields);
        match reassign_expr_columns(Arc::clone(&expr), &subschema) {
            Ok(subset) => {
                let w = weight(schema, &columns);
                (subset, columns, w)
            }
            Err(_) => {
                let all: Vec<usize> = (0..schema.fields().len()).collect();
                let w = weight(schema, &all);
                (Arc::clone(&expr), all, w)
            }
        }
    };
    let sel = selectivity_prior(&expr);
    let (seen, kept) = prior_counts(sel);
    Ok(Conj {
        cost: cost_of(&expr),
        expr,
        subset,
        columns,
        used_weight,
        seen,
        kept,
    })
}

fn split_or(expr: &Arc<dyn PhysicalExpr>, out: &mut Vec<Arc<dyn PhysicalExpr>>) {
    if let Some(b) = expr.as_ref().downcast_ref::<BinaryExpr>()
        && *b.op() == Operator::Or
    {
        split_or(b.left(), out);
        split_or(b.right(), out);
        return;
    }
    out.push(Arc::clone(expr));
}

fn plan_branches(
    predicate: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> Result<Option<Vec<Branch>>> {
    let mut disjuncts = Vec::new();
    split_or(predicate, &mut disjuncts);
    let mut branches = Vec::with_capacity(disjuncts.len());
    for disjunct in disjuncts {
        let parts = split_conjunction(&disjunct);
        let mut planned = Vec::with_capacity(parts.len());
        let mut sel = 1.0f64;
        let mut cost = 0u32;
        for part in parts {
            let part = Arc::clone(part);
            if unsafe_expr(&part, schema) {
                return Ok(None);
            }
            let conj = make_conj(part, schema)?;
            sel *= selectivity_prior(&conj.expr);
            cost = cost.saturating_add(conj.cost);
            planned.push(conj);
        }
        let (seen, kept) = prior_counts(sel);
        branches.push(Branch {
            conjuncts: planned,
            cost: cost.max(1),
            seen,
            kept,
        });
    }
    // A conjunction of two comparisons is left to `FilterExec`. TPC-H Q14 is a month of
    // `l_shipdate`: the first bound keeps about half the rows, and copying that half so the
    // second comparison can skip the rest costs more than the comparison. At SF10, 8 threads,
    // that copy made Q14 6–7% slower. A comparison, or a comparison of one cast, costs at most
    // [`CHEAP`]; anything heavier still takes the progressive path.
    let worth = worth_replacing(&branches);
    Ok(worth.then_some(branches))
}

/// A column comparison, or one cast of a column compared with a literal.
const CHEAP: u32 = 4;

fn worth_replacing(branches: &[Branch]) -> bool {
    if branches.len() != 1 {
        return !branches.is_empty();
    }
    let conj = &branches[0].conjuncts;
    conj.len() > 2 || (conj.len() == 2 && conj.iter().any(|c| c.cost > CHEAP))
}

fn count_true(mask: &BooleanArray) -> usize {
    mask.values().count_set_bits()
}

fn all_set(n: usize) -> BooleanArray {
    BooleanArray::new(BooleanBuffer::new_set(n), None)
}

fn all_unset(n: usize) -> BooleanArray {
    BooleanArray::new(BooleanBuffer::new_unset(n), None)
}

fn bit_and(a: &BooleanArray, b: &BooleanArray) -> BooleanArray {
    BooleanArray::new(a.values() & b.values(), None)
}

fn bit_or(a: &BooleanArray, b: &BooleanArray) -> BooleanArray {
    BooleanArray::new(a.values() | b.values(), None)
}

fn bit_not(a: &BooleanArray) -> BooleanArray {
    BooleanArray::new(!a.values(), None)
}

/// True where `values` is true. A null is not true, which is what `WHERE` keeps.
fn trues_only(values: &BooleanArray) -> BooleanArray {
    match values.nulls() {
        None => BooleanArray::new(values.values().clone(), None),
        Some(nulls) => BooleanArray::new(values.values() & nulls.inner(), None),
    }
}

fn bools_of(value: ColumnarValue, rows: usize) -> Result<BooleanArray> {
    let array = value.into_array(rows)?;
    let bools = as_boolean_array(&array)?;
    Ok(trues_only(bools))
}

/// The rows of `batch` where `expr` is true.
fn holds(expr: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> Result<BooleanArray> {
    match super::compare::evaluate(expr, batch) {
        Some(values) => Ok(trues_only(&values)),
        None => bools_of(expr.evaluate(batch)?, batch.num_rows()),
    }
}

fn true_indices(mask: &BooleanArray) -> Vec<u32> {
    let mut out = Vec::with_capacity(mask.true_count());
    out.extend(mask.values().set_indices_u32());
    out
}

fn remap(index: Option<Vec<u32>>, mask: &BooleanArray) -> Vec<u32> {
    let chosen = true_indices(mask);
    match index {
        None => chosen,
        Some(prev) => chosen.into_iter().map(|i| prev[i as usize]).collect(),
    }
}

/// `local`, one entry per true of `mask`, placed back into `mask`'s length. A false in `mask`
/// stays false.
fn expand(mask: &BooleanArray, local: &BooleanArray) -> BooleanArray {
    debug_assert_eq!(local.len(), mask.true_count());
    if local.true_count() == local.len() {
        return BooleanArray::new(mask.values().clone(), None);
    }
    let mut keep = vec![false; mask.len()];
    let mut k = 0;
    for (start, end) in mask.values().set_slices() {
        for slot in &mut keep[start..end] {
            *slot = local.value(k);
            k += 1;
        }
    }
    BooleanArray::from(keep)
}

/// `local` over `index` written into a mask of length `n`.
fn place(n: usize, index: &[u32], local: &BooleanArray) -> BooleanArray {
    debug_assert_eq!(index.len(), local.len());
    let mut keep = vec![false; n];
    for (row, &orig) in index.iter().enumerate() {
        if local.value(row) {
            keep[orig as usize] = true;
        }
    }
    BooleanArray::from(keep)
}

fn filter_columns(
    batch: &RecordBatch,
    columns: &[usize],
    mask: &BooleanArray,
) -> Result<RecordBatch> {
    let fields: Vec<_> = columns
        .iter()
        .map(|&i| batch.schema().field(i).clone())
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let arrays = columns
        .iter()
        .map(|&i| Ok(arrow::compute::filter(batch.column(i), mask)?))
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(schema, arrays)?)
}

fn order_of(conjuncts: &[Conj]) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..conjuncts.len()).collect();
    idx.sort_by(|&a, &b| {
        rank_and(conjuncts[a].cost, conjuncts[a].seen, conjuncts[a].kept)
            .cmp(&rank_and(
                conjuncts[b].cost,
                conjuncts[b].seen,
                conjuncts[b].kept,
            ))
            .then(a.cmp(&b))
    });
    idx
}

/// What a predicate kept of one batch.
enum Survivors {
    /// A mask with one entry per row of the batch that was evaluated.
    Mask(BooleanArray),
    /// The batch after a conjunct's shrink dropped the rows an earlier one rejected, and a mask over
    /// that smaller batch. Nothing maps these rows back to the input: the caller takes its output
    /// from this batch, so the rejected rows are copied out once, not once to evaluate and again to
    /// answer.
    Shrunk(RecordBatch, BooleanArray),
}

/// Which rows of `batch` every conjunct keeps. `batch` is shrunk inside the call. With `direct`
/// unset, the returned mask has one entry per row of the batch that was passed in. With it set, a
/// batch that was shrunk is returned as it is, with a mask over it, and no row index is kept.
fn run_conjuncts(
    mut batch: RecordBatch,
    conjuncts: &mut [Conj],
    all_weight: usize,
    direct: bool,
) -> Result<Survivors> {
    let input_rows = batch.num_rows();
    if input_rows == 0 {
        return Ok(Survivors::Mask(all_unset(0)));
    }
    let mut shrunk = false;
    let mut index: Option<Vec<u32>> = None;
    let mut mask: Option<BooleanArray> = None;
    let order = order_of(conjuncts);
    for (step_i, &ci) in order.iter().enumerate() {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(Survivors::Mask(all_unset(input_rows)));
        }
        let live = mask.as_ref().map(count_true).unwrap_or(rows);
        if live == 0 {
            return Ok(Survivors::Mask(all_unset(input_rows)));
        }
        let remain: u32 = order[step_i + 1..]
            .iter()
            .map(|&j| conjuncts[j].cost)
            .fold(0, u32::saturating_add);
        let how = step(
            live,
            rows,
            all_weight,
            conjuncts[ci].used_weight,
            conjuncts[ci].cost,
            remain,
        );
        let passed = match how {
            Step::Full => {
                let got = holds(&conjuncts[ci].expr, &batch)?;
                match &mask {
                    Some(m) => bit_and(m, &got),
                    None => got,
                }
            }
            Step::Select => {
                let m = mask.as_ref().expect("a selection has rows already dropped");
                let small = filter_columns(&batch, &conjuncts[ci].columns, m)?;
                let got = holds(&conjuncts[ci].subset, &small)?;
                expand(m, &got)
            }
            Step::Shrink => {
                let m = mask.take().expect("a shrink has rows already dropped");
                let shrunk_batch = filter_record_batch(&batch, &m)?;
                if !direct {
                    index = Some(remap(index.take(), &m));
                }
                shrunk = true;
                batch = shrunk_batch;
                holds(&conjuncts[ci].expr, &batch)?
            }
        };
        let kept = count_true(&passed) as u64;
        conjuncts[ci].seen = conjuncts[ci].seen.saturating_add(live as u64);
        conjuncts[ci].kept = conjuncts[ci].kept.saturating_add(kept);
        if kept as usize == batch.num_rows() {
            mask = None;
        } else {
            mask = Some(passed);
        }
    }
    let local = match mask {
        None => all_set(batch.num_rows()),
        Some(m) => m,
    };
    Ok(match index {
        None if shrunk => Survivors::Shrunk(batch, local),
        None => Survivors::Mask(local),
        Some(ix) => Survivors::Mask(place(input_rows, &ix, &local)),
    })
}

/// Which rows of `batch` one branch keeps. `undecided`, when set, is the only rows still open.
fn eval_branch(
    batch: &RecordBatch,
    undecided: Option<&BooleanArray>,
    conjuncts: &mut [Conj],
    all_weight: usize,
    direct: bool,
) -> Result<Survivors> {
    let n = batch.num_rows();
    let (working, indices) = match undecided {
        None => (batch.clone(), None),
        Some(mask) if count_true(mask) == n => (batch.clone(), None),
        Some(mask) if count_true(mask) == 0 => return Ok(Survivors::Mask(all_unset(n))),
        Some(mask) => (filter_record_batch(batch, mask)?, Some(true_indices(mask))),
    };
    // Only a branch that sees every row can hand its shrunk batch back: the others are or-ed
    // into a mask over the input.
    let direct = direct && indices.is_none() && undecided.is_none();
    Ok(
        match (
            run_conjuncts(working, conjuncts, all_weight, direct)?,
            indices,
        ) {
            (Survivors::Mask(local), Some(ix)) => Survivors::Mask(place(n, &ix, &local)),
            (kept, _) => kept,
        },
    )
}

fn branch_order(branches: &[Branch]) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..branches.len()).collect();
    idx.sort_by(|&a, &b| {
        rank_or(branches[a].cost, branches[a].seen, branches[a].kept)
            .cmp(&rank_or(
                branches[b].cost,
                branches[b].seen,
                branches[b].kept,
            ))
            .then(a.cmp(&b))
    });
    idx
}

fn eval_predicate(
    batch: &RecordBatch,
    branches: &mut [Branch],
    all_weight: usize,
) -> Result<Survivors> {
    let n = batch.num_rows();
    if n == 0 {
        return Ok(Survivors::Mask(all_unset(0)));
    }
    if branches.len() == 1 {
        return eval_branch(batch, None, &mut branches[0].conjuncts, all_weight, true);
    }
    let mut undecided: Option<BooleanArray> = None;
    let mut kept: Option<BooleanArray> = None;
    let order = branch_order(branches);
    for bi in order {
        let incoming = undecided.as_ref().map(count_true).unwrap_or(n);
        if incoming == 0 {
            break;
        }
        let Survivors::Mask(pass) = eval_branch(
            batch,
            undecided.as_ref(),
            &mut branches[bi].conjuncts,
            all_weight,
            false,
        )?
        else {
            unreachable!("a branch that is not direct returns a mask");
        };
        let got = count_true(&pass) as u64;
        branches[bi].seen = branches[bi].seen.saturating_add(incoming as u64);
        branches[bi].kept = branches[bi].kept.saturating_add(got);
        kept = Some(match &kept {
            None => pass.clone(),
            Some(k) => bit_or(k, &pass),
        });
        let rejected = bit_not(&pass);
        undecided = Some(match &undecided {
            None => rejected,
            Some(u) => bit_and(u, &rejected),
        });
    }
    Ok(Survivors::Mask(kept.unwrap_or_else(|| all_unset(n))))
}

fn align(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    if batch.schema().as_ref() == schema.as_ref() {
        Ok(batch)
    } else {
        Ok(batch.with_schema(Arc::clone(schema))?)
    }
}

/// A batch with no columns still has a row count: a `count(*)` above a filter reads it.
fn row_count(rows: usize, schema: &SchemaRef) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )?)
}

fn take_rows(
    batch: &RecordBatch,
    mask: &BooleanArray,
    projection: Option<&[usize]>,
    schema: &SchemaRef,
) -> Result<RecordBatch> {
    let kept = if batch.num_rows() == 0 {
        0
    } else {
        count_true(mask)
    };
    let indexes: Vec<usize> = match projection {
        Some(p) => p.to_vec(),
        None => (0..batch.num_columns()).collect(),
    };
    // No output columns: the row count is the only thing a `count(*)` can read.
    if indexes.is_empty() {
        return row_count(kept, schema);
    }
    if kept == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    if kept == batch.num_rows() {
        let projected = match projection {
            Some(p) => batch.project(p)?,
            None => batch.clone(),
        };
        return align(projected, schema);
    }
    let arrays = indexes
        .iter()
        .map(|&i| Ok(arrow::compute::filter(batch.column(i), mask)?))
        .collect::<Result<Vec<_>>>()?;
    match RecordBatch::try_new(Arc::clone(schema), arrays) {
        Ok(batch) => Ok(batch),
        Err(_) => {
            let projected = match projection {
                Some(p) => batch.project(p)?,
                None => batch.clone(),
            };
            align(filter_record_batch(&projected, mask)?, schema)
        }
    }
}

/// A `FilterExec` whose predicate is evaluated conjunct by conjunct.
pub(super) struct ProgressiveFilterExec {
    predicate: Arc<dyn PhysicalExpr>,
    branches: Vec<Branch>,
    input: Arc<dyn ExecutionPlan>,
    projection: Option<Vec<usize>>,
    batch_size: usize,
    fetch: Option<usize>,
    props: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ProgressiveFilterExec {
    fn from_filter(filter: &FilterExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let predicate = Arc::clone(filter.predicate());
        let schema = filter.input().schema();
        let Some(branches) = plan_branches(&predicate, schema.as_ref())? else {
            return Ok(None);
        };
        let projection = filter.projection().as_ref().map(|p| p.as_ref().to_vec());
        Ok(Some(Arc::new(Self {
            predicate,
            branches,
            input: Arc::clone(filter.input()),
            projection,
            batch_size: filter.batch_size(),
            fetch: filter.fetch(),
            props: Arc::clone(filter.properties()),
            metrics: ExecutionPlanMetricsSet::new(),
        })))
    }
}

impl std::fmt::Debug for ProgressiveFilterExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProgressiveFilterExec")
            .field("predicate", &self.predicate)
            .finish()
    }
}

impl DisplayAs for ProgressiveFilterExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "ProgressiveFilterExec: {}", self.predicate)
    }
}

impl ExecutionPlan for ProgressiveFilterExec {
    fn name(&self) -> &str {
        "ProgressiveFilterExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.predicate.apply(f)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = children.pop().expect("one child");
        if input.schema() == self.input.schema() {
            return Ok(Arc::new(Self {
                predicate: Arc::clone(&self.predicate),
                branches: self.branches.clone(),
                input,
                projection: self.projection.clone(),
                batch_size: self.batch_size,
                fetch: self.fetch,
                props: Arc::clone(&self.props),
                metrics: ExecutionPlanMetricsSet::new(),
            }));
        }
        let rebuilt = FilterExecBuilder::new(Arc::clone(&self.predicate), input)
            .with_batch_size(self.batch_size)
            .with_fetch(self.fetch)
            .apply_projection(self.projection.clone())?
            .build()?;
        Ok(Self::from_filter(&rebuilt)?.unwrap_or_else(|| Arc::new(rebuilt) as _))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let all_weight = weight(
            input.schema().as_ref(),
            &(0..input.schema().fields().len()).collect::<Vec<_>>(),
        );
        Ok(Box::pin(ProgressiveStream {
            schema: self.schema(),
            input,
            branches: self.branches.clone(),
            projection: self.projection.clone(),
            coalescer: LimitedBatchCoalescer::new(self.schema(), self.batch_size, self.fetch),
            baseline: BaselineMetrics::new(&self.metrics, partition),
            input_done: false,
            all_weight,
            shrunk_batches: MetricBuilder::new(&self.metrics).counter("shrunk_batches", partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::LowerEqual
    }
}

struct ProgressiveStream {
    schema: SchemaRef,
    input: SendableRecordBatchStream,
    branches: Vec<Branch>,
    projection: Option<Vec<usize>>,
    coalescer: LimitedBatchCoalescer,
    baseline: BaselineMetrics,
    input_done: bool,
    all_weight: usize,
    /// Batches whose output came from the batch a shrink left, not from the input.
    shrunk_batches: Count,
}

impl ProgressiveStream {
    fn fail(baseline: &BaselineMetrics, err: DataFusionError) -> Poll<Option<Result<RecordBatch>>> {
        baseline.record_poll(Poll::Ready(Some(Err(err))))
    }
}

impl RecordBatchStream for ProgressiveStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl futures::Stream for ProgressiveStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(batch) = this.coalescer.next_completed_batch() {
                return this.baseline.record_poll(Poll::Ready(Some(Ok(batch))));
            }
            if this.input_done {
                return this.baseline.record_poll(Poll::Ready(None));
            }
            match ready!(this.input.poll_next_unpin(cx)) {
                None => {
                    if let Err(err) = this.coalescer.finish() {
                        return Self::fail(&this.baseline, err);
                    }
                    this.input_done = true;
                }
                Some(Err(err)) => return Self::fail(&this.baseline, err),
                Some(Ok(batch)) => {
                    let status = {
                        let _timer = this.baseline.elapsed_compute().timer();
                        let survivors =
                            match eval_predicate(&batch, &mut this.branches, this.all_weight) {
                                Ok(survivors) => survivors,
                                Err(err) => return Self::fail(&this.baseline, err),
                            };
                        let (from, mask) = match &survivors {
                            Survivors::Mask(mask) => (&batch, mask),
                            Survivors::Shrunk(shrunk, mask) => {
                                this.shrunk_batches.add(1);
                                (shrunk, mask)
                            }
                        };
                        let out =
                            match take_rows(from, mask, this.projection.as_deref(), &this.schema) {
                                Ok(out) => out,
                                Err(err) => return Self::fail(&this.baseline, err),
                            };
                        if out.num_rows() == 0 {
                            None
                        } else {
                            match this.coalescer.push_batch(out) {
                                Ok(status) => Some(status),
                                Err(err) => return Self::fail(&this.baseline, err),
                            }
                        }
                    };
                    if status == Some(PushBatchStatus::LimitReached) {
                        if let Err(err) = this.coalescer.finish() {
                            return Self::fail(&this.baseline, err);
                        }
                        this.input_done = true;
                    }
                }
            }
        }
    }
}

/// Replaces a `FilterExec` of two or more safe conjuncts with [`ProgressiveFilterExec`].
#[derive(Debug, Default)]
pub(super) struct ProgressiveFilters;

impl PhysicalOptimizerRule for ProgressiveFilters {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|p| {
            let Some(filter) = p.downcast_ref::<FilterExec>() else {
                return Ok(Transformed::no(p));
            };
            match ProgressiveFilterExec::from_filter(filter)? {
                Some(exec) => Ok(Transformed::yes(exec)),
                None => Ok(Transformed::no(p)),
            }
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "progressive_filters"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::{Step, rank_and, rank_or, step};

    #[test]
    fn a_conjunct_that_drops_rows_cheaply_sorts_first() {
        let selective = rank_and(2, 64, 6);
        let mild = rank_and(2, 64, 32);
        let keeps_all = rank_and(1, 64, 64);
        assert!(selective < mild);
        assert!(mild < keeps_all);
    }

    #[test]
    fn an_or_branch_that_keeps_rows_cheaply_sorts_first() {
        let often = rank_or(2, 64, 32);
        let rarely = rank_or(2, 64, 6);
        let never = rank_or(2, 64, 0);
        assert!(often < rarely);
        assert!(rarely < never);
    }

    #[test]
    fn the_cheaper_of_a_full_evaluation_a_selection_and_a_shrink_is_the_one_used() {
        assert_eq!(step(100, 100, 4, 1, 2, 8), Step::Full);
        // Ten of a hundred rows remain, four columns to copy, and more conjuncts after this one.
        assert_eq!(step(10, 100, 4, 1, 2, 8), Step::Shrink);
        // One column of a wide batch, an expensive conjunct, and nothing after it.
        assert_eq!(step(90, 100, 20, 1, 50, 0), Step::Select);
        // Dropping ten rows is not worth copying twenty columns for a cheap comparison.
        assert_eq!(step(90, 100, 20, 1, 2, 0), Step::Full);
    }
}
