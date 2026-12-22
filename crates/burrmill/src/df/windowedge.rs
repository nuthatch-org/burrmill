//! Window functions whose edge cases differ between DuckDB and DataFusion (#427). Each stays a
//! window function: a `Window` node cannot hold anything else.
//!
//! - `nth_value(x, n)` with a literal `n` below 1 is NULL; DataFusion counts from the end for a
//!   negative `n` and refuses 0.
//! - `lead(x, 0)` and `lag(x, 0)` are `x` itself, NULL or not, whatever the default and `IGNORE
//!   NULLS` say; DataFusion answers the default for a NULL. An offset that is NULL gives NULL.
//!
//! And one where DataFusion's streaming window is wrong ([`WholeInput`]).
//!
//! (`bit_xor` over an empty frame is NULL in DuckDB and 0 in DataFusion; that one is rewritten in
//! `dialect.rs`, where an expression can wrap the window.)

use std::sync::Arc;

use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::expr::{WindowFunction, WindowFunctionDefinition};
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{Expr, WindowFrame, WindowFrameBound, WindowFrameUnits, lit};
use datafusion_optimizer::simplify_expressions::ExprSimplifier;
use datafusion_physical_expr::LexOrdering;
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion_physical_plan::{ExecutionPlan, ExecutionPlanProperties, InputOrderMode};

/// `Some(None)` for a NULL literal, `Some(Some(n))` for an integer one.
fn integer(e: &Expr) -> Option<Option<i128>> {
    let Expr::Literal(v, _) = e else {
        return None;
    };
    if v.is_null() {
        return Some(None);
    }
    match v {
        ScalarValue::Int8(Some(n)) => Some(Some(i128::from(*n))),
        ScalarValue::Int16(Some(n)) => Some(Some(i128::from(*n))),
        ScalarValue::Int32(Some(n)) => Some(Some(i128::from(*n))),
        ScalarValue::Int64(Some(n)) => Some(Some(i128::from(*n))),
        ScalarValue::UInt8(Some(n)) => Some(Some(i128::from(*n))),
        ScalarValue::UInt16(Some(n)) => Some(Some(i128::from(*n))),
        ScalarValue::UInt32(Some(n)) => Some(Some(i128::from(*n))),
        ScalarValue::UInt64(Some(n)) => Some(Some(i128::from(*n))),
        _ => None,
    }
}

/// An offset or place that is a constant expression (`try_cast('bad' AS BIGINT)`), as the literal
/// it evaluates to. One that fails (`1 // 0`) is left: DuckDB fails when a row reaches the window,
/// and DataFusion answers (still wrong, test_streaming_nthvalue.test:105).
fn fold_offset(wf: &mut WindowFunction) -> bool {
    let e = &wf.params.args[1];
    if matches!(e, Expr::Literal(..)) || !e.column_refs().is_empty() || e.is_volatile() {
        return false;
    }
    match ExprSimplifier::new(SimplifyContext::default()).simplify(e.clone()) {
        Ok(v @ Expr::Literal(..)) => {
            wf.params.args[1] = v;
            true
        }
        _ => false,
    }
}

pub fn rewrite(mut wf: WindowFunction) -> Transformed<Expr> {
    let name = match &wf.fun {
        WindowFunctionDefinition::AggregateUDF(u) => u.name().to_string(),
        WindowFunctionDefinition::WindowUDF(u) => u.name().to_string(),
    };
    let takes_offset = matches!(
        (name.as_str(), wf.params.args.len()),
        ("nth_value", 2) | ("lead" | "lag", 2 | 3)
    );
    let changed = takes_offset && fold_offset(&mut wf);
    let offset = match takes_offset {
        true => integer(&wf.params.args[1]),
        false => None,
    };
    let lead = name != "nth_value";
    match (lead, offset) {
        // A place no frame reaches.
        (false, Some(n)) if n.is_none_or(|n| n < 1) => {
            wf.params.args[1] = lit(i64::MAX);
            Transformed::yes(Expr::from(wf))
        }
        (true, Some(None)) => {
            wf.fun = WindowFunctionDefinition::AggregateUDF(
                datafusion_functions_aggregate::nth_value::nth_value_udaf(),
            );
            wf.params.args = vec![wf.params.args[0].clone(), lit(i64::MAX)];
            wf.params.null_treatment = None;
            Transformed::yes(Expr::from(wf))
        }
        // The row's own value: the last of the rows from the partition's start to it. A frame of
        // that row alone would need a sliding accumulator, which `last_value` has not.
        (true, Some(Some(0))) => {
            wf.fun = WindowFunctionDefinition::AggregateUDF(
                datafusion_functions_aggregate::first_last::last_value_udaf(),
            );
            wf.params.args.truncate(1);
            wf.params.null_treatment = None;
            wf.params.window_frame = WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                WindowFrameBound::CurrentRow,
            );
            Transformed::yes(Expr::from(wf))
        }
        _ => Transformed::new_transformed(Expr::from(wf), changed),
    }
}

/// A `RANGE` frame that ends `n PRECEDING` is computed over its whole partition.
///
/// DataFusion's `BoundedWindowAggExec` takes such an end as final once it reaches the last buffered
/// row, on the ground that `key - n` is behind the current row. A NULL key has no `key - n`: its
/// frame ends with its peers, which may continue in the next batch. Nor does an infinity, or a float
/// too large for `n` to change. `count(*) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND 1
/// PRECEDING)` answered 8192 for a NULL `k` of 8193 rows. `WindowAggExec` reads all its input first,
/// and [`super::heldinput::HeldInput`], which must come after this rule, charges what it holds.
#[derive(Debug)]
pub(super) struct WholeInput;

fn ends_behind(frame: &WindowFrame) -> bool {
    if frame.units != WindowFrameUnits::Range {
        return false;
    }
    // `0 PRECEDING` is `CURRENT ROW`, which DataFusion holds back until a later key arrives.
    let WindowFrameBound::Preceding(n) = &frame.end_bound else {
        return false;
    };
    !n.is_null() && ScalarValue::new_zero(&n.data_type()).is_ok_and(|zero| *n != zero)
}

impl PhysicalOptimizerRule for WholeInput {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|p| {
            let Some(w) = p.downcast_ref::<BoundedWindowAggExec>() else {
                return Ok(Transformed::no(p));
            };
            if !w
                .window_expr()
                .iter()
                .any(|e| ends_behind(e.get_window_frame()))
            {
                return Ok(Transformed::no(p));
            }
            let repartition = !w.partition_keys().is_empty();
            let mut input = Arc::clone(w.input());
            let whole = WindowAggExec::try_new(
                w.window_expr().to_vec(),
                Arc::clone(&input),
                repartition,
            )?;
            // A window that streamed over input in another order now needs it sorted.
            if w.input_order_mode != InputOrderMode::Sorted
                && let Some(Some(required)) = whole.required_input_ordering().into_iter().next()
            {
                let ordering = LexOrdering::from(required.into_single());
                if !input
                    .equivalence_properties()
                    .ordering_satisfy(ordering.clone())?
                {
                    let preserve = input.output_partitioning().partition_count() > 1;
                    input = Arc::new(
                        SortExec::new(ordering, input).with_preserve_partitioning(preserve),
                    );
                }
                return Ok(Transformed::yes(Arc::new(WindowAggExec::try_new(
                    w.window_expr().to_vec(),
                    input,
                    repartition,
                )?) as Arc<dyn ExecutionPlan>));
            }
            Ok(Transformed::yes(Arc::new(whole) as Arc<dyn ExecutionPlan>))
        })
        .data()
    }

    fn name(&self) -> &str {
        "WholeInput"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
