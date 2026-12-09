//! Window functions whose edge cases differ between DuckDB and DataFusion (#427). Each stays a
//! window function: a `Window` node cannot hold anything else.
//!
//! - `nth_value(x, n)` with a literal `n` below 1 is NULL; DataFusion counts from the end for a
//!   negative `n` and refuses 0.
//! - `lead(x, 0)` and `lag(x, 0)` are `x` itself, NULL or not, whatever the default and `IGNORE
//!   NULLS` say; DataFusion answers the default for a NULL. An offset that is NULL gives NULL.
//!
//! (`bit_xor` over an empty frame is NULL in DuckDB and 0 in DataFusion; that one is rewritten in
//! `dialect.rs`, where an expression can wrap the window.)

use datafusion_common::ScalarValue;
use datafusion_common::tree_node::Transformed;
use datafusion_expr::expr::{WindowFunction, WindowFunctionDefinition};
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{Expr, WindowFrame, WindowFrameBound, WindowFrameUnits, lit};
use datafusion_optimizer::simplify_expressions::ExprSimplifier;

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
