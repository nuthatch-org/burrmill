//! `DistinctSplit`: `COUNT(DISTINCT x)` beside other aggregates, planned in two levels.
//!
//! DataFusion keeps a set per group, in both aggregation phases, for a distinct count its own
//! rewrite cannot take apart when other aggregates share the query. On graph-allocations that made
//! `deployment_signal` 32 ms against DuckDB's 8; grouped first by `(k, x)` and then by `k`, 13.
//!
//! The inner aggregate groups by the keys and `x`, with each other aggregate taken per `(k, x)`;
//! the outer groups by the keys, counts `x` (NULL not counted, as DISTINCT does not) and folds the
//! partials: counts summed, sums summed, minimum and maximum of each. A checked sum split this way
//! may refuse on a partial past 38 digits where the whole would fit. That is a refusal, never a
//! different answer. A checked average over an integer is split into its exact sum and its count,
//! and the outer projection divides them: 64-bit signed values over any table cannot pass 38
//! digits, so its answer and refusals are the same. Outputs keep their names and types.

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::Transformed;
use datafusion_common::{Column, DFSchema, Result, ScalarValue};
use datafusion_expr::expr::AggregateFunction;
use datafusion_expr::logical_plan::{Aggregate, Projection};
use datafusion_expr::{
    AggregateUDF, BinaryExpr, Cast, Expr, ExprSchemable, LogicalPlan, Operator,
};
use datafusion_optimizer::analyzer::AnalyzerRule;

use super::checked::{CheckedAgg, Mode, sum_type};

#[derive(Debug, Default)]
pub struct DistinctSplit;

impl AnalyzerRule for DistinctSplit {
    fn name(&self) -> &str {
        "distinct_split"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        super::dag::transform_up(plan, |p, _| match &p {
            LogicalPlan::Aggregate(a) => Ok(match split(a)? {
                Some(n) => Transformed::yes(n),
                None => Transformed::no(p),
            }),
            _ => Ok(Transformed::no(p)),
        })
        .map(|t| t.data)
    }
}

fn unalias(e: &Expr) -> &Expr {
    match e {
        Expr::Alias(a) => unalias(&a.expr),
        e => e,
    }
}

fn call(func: Arc<AggregateUDF>, args: Vec<Expr>) -> Expr {
    Expr::AggregateFunction(AggregateFunction::new_udf(
        func,
        args,
        false,
        None,
        vec![],
        None,
    ))
}

/// What an output column of the outer aggregate is.
enum Output {
    /// One outer aggregate, cast back if its type changed.
    Column { name: String, recount: bool },
    /// A checked average, from an outer exact sum and an outer total count.
    Avg { sum: String, count: String },
}

/// Whether `e`, under casts and aliases, is a signed integer of 64 bits or narrower.
fn signed_integer(e: &Expr, schema: &DFSchema) -> bool {
    let mut e = e;
    loop {
        match e {
            Expr::Alias(a) => e = &a.expr,
            Expr::Cast(c) => e = &c.expr,
            _ => break,
        }
    }
    e.get_type(schema).is_ok_and(|t| {
        matches!(
            t,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        )
    })
}

fn split(a: &Aggregate) -> Result<Option<LogicalPlan>> {
    if a.group_expr
        .iter()
        .any(|g| matches!(g, Expr::GroupingSet(_)))
    {
        return Ok(None);
    }
    let mut distinct_arg: Option<&Expr> = None;
    for e in &a.aggr_expr {
        let Expr::AggregateFunction(f) = unalias(e) else {
            return Ok(None);
        };
        let p = &f.params;
        if p.filter.is_some() || !p.order_by.is_empty() {
            return Ok(None);
        }
        let name = f.func.name();
        if p.distinct {
            if name != "count" || p.args.len() != 1 {
                return Ok(None);
            }
            match distinct_arg {
                Some(x) if *x != p.args[0] => return Ok(None),
                _ => distinct_arg = Some(&p.args[0]),
            }
        } else if !matches!(
            name,
            "count" | "sum" | "checked_sum" | "checked_avg" | "min" | "max"
        ) {
            return Ok(None);
        }
    }
    let Some(x) = distinct_arg.cloned() else {
        return Ok(None);
    };
    // Only worth it, and only exercised, with something beside the distinct count.
    if a.aggr_expr
        .iter()
        .all(|e| matches!(unalias(e), Expr::AggregateFunction(f) if f.params.distinct))
    {
        return Ok(None);
    }

    let keys = a.group_expr.len();
    let mut inner_group = a.group_expr.clone();
    inner_group.push(x.alias("__distinct"));
    let input_schema = a.input.schema();
    let sum = datafusion_functions_aggregate::sum::sum_udaf();
    let count = datafusion_functions_aggregate::count::count_udaf();
    let col = |name: &str| Expr::Column(Column::new_unqualified(name));
    let mut inner_aggr = Vec::new();
    let mut outer_aggr = Vec::new();
    let mut outputs = Vec::new();
    for (i, e) in a.aggr_expr.iter().enumerate() {
        let Expr::AggregateFunction(f) = unalias(e) else {
            unreachable!()
        };
        if f.params.distinct {
            let name = format!("__out_{i}");
            outer_aggr.push(call(Arc::clone(&count), vec![col("__distinct")]).alias(&name));
            outputs.push(Output::Column {
                name,
                recount: false,
            });
        } else if f.func.name() == "checked_avg" {
            let [arg] = f.params.args.as_slice() else {
                return Ok(None);
            };
            let Ok(arg_ty) = arg.get_type(input_schema) else {
                return Ok(None);
            };
            let Some(out_ty) = sum_type(&arg_ty) else {
                return Ok(None);
            };
            // Only values from a signed integer of 64 bits or fewer: 2^63 rows of them cannot
            // pass 38 digits, so the outer sum refuses where the unsplit average would not.
            if !signed_integer(arg, input_schema) {
                return Ok(None);
            }
            let sum_udaf = CheckedAgg::udaf(Mode::Sum, Some(out_ty));
            let sum_part = format!("__part_{i}_sum");
            let count_part = format!("__part_{i}_count");
            inner_aggr.push(call(Arc::clone(&sum_udaf), vec![arg.clone()]).alias(&sum_part));
            inner_aggr.push(call(Arc::clone(&count), vec![arg.clone()]).alias(&count_part));
            let sum_name = format!("__out_{i}_sum");
            let count_name = format!("__out_{i}_count");
            outer_aggr.push(call(sum_udaf, vec![col(&sum_part)]).alias(&sum_name));
            outer_aggr.push(call(Arc::clone(&sum), vec![col(&count_part)]).alias(&count_name));
            outputs.push(Output::Avg {
                sum: sum_name,
                count: count_name,
            });
        } else {
            let part = format!("__part_{i}");
            inner_aggr.push(
                call(Arc::clone(&f.func), f.params.args.clone()).alias(&part),
            );
            let name = format!("__out_{i}");
            let (expr, recount) = match f.func.name() {
                "count" => (call(Arc::clone(&sum), vec![col(&part)]), true),
                _ => (call(Arc::clone(&f.func), vec![col(&part)]), false),
            };
            outer_aggr.push(expr.alias(&name));
            outputs.push(Output::Column { name, recount });
        }
    }
    let inner = Aggregate::try_new(Arc::clone(&a.input), inner_group, inner_aggr)?;
    let inner_schema = Arc::clone(&inner.schema);
    let inner = Arc::new(LogicalPlan::Aggregate(inner));

    let outer_group: Vec<Expr> = (0..keys)
        .map(|j| Expr::Column(Column::from(inner_schema.qualified_field(j))))
        .collect();
    let outer = Aggregate::try_new(inner, outer_group, outer_aggr)?;
    let outer = Arc::new(LogicalPlan::Aggregate(outer));

    // The original aggregate's schema, name for name and type for type.
    let mut exprs = Vec::with_capacity(a.schema.fields().len());
    for j in 0..a.schema.fields().len() {
        let (q, field) = a.schema.qualified_field(j);
        let e = if j < keys {
            Expr::Column(Column::from(outer.schema().qualified_field(j)))
        } else {
            let i = j - keys;
            let (c, recount) = match &outputs[i] {
                Output::Column { name, recount } => (col(name), *recount),
                Output::Avg { sum, count } => {
                    let s = Expr::Cast(Cast::new(Box::new(col(sum)), DataType::Float64));
                    let n = Expr::Cast(Cast::new(Box::new(col(count)), DataType::Float64));
                    let ratio = Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(s),
                        Operator::Divide,
                        Box::new(n.clone()),
                    ));
                    let zero = Expr::Literal(ScalarValue::Float64(Some(0.0)), None);
                    let unset = Expr::Literal(ScalarValue::Float64(None), None);
                    let case = Expr::Case(datafusion_expr::expr::Case::new(
                        None,
                        vec![(
                            Box::new(Expr::BinaryExpr(BinaryExpr::new(
                                Box::new(n),
                                Operator::Eq,
                                Box::new(zero),
                            ))),
                            Box::new(unset),
                        )],
                        Some(Box::new(ratio)),
                    ));
                    (case, false)
                }
            };
            let t = c.get_type(outer.schema())?;
            if recount || t != *field.data_type() {
                Expr::Cast(Cast::new(Box::new(c), field.data_type().clone()))
            } else {
                c
            }
        };
        exprs.push(e.alias_qualified(q.cloned(), field.name()));
    }
    Ok(Some(LogicalPlan::Projection(Projection::try_new(
        exprs, outer,
    )?)))
}
