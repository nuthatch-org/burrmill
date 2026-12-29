//! `ShiftedSums`: `sum(x), sum(x + 1), sum(x + 2)` as one `sum(x)` and one `count(x)`.
//!
//! ClickBench Q30 is 90 such sums over one SMALLINT, which read 89 added columns and folded 90.
//! `sum(x + c)` is `sum(x) + c * count(x)`, as DuckDB rewrites it. DataFusion has the same rewrite,
//! but over `+`, which `CheckedArithmetic` has made `checked_add` before it could apply.
//!
//! Burrmill types the constant as the column where it fits, so `x + c` on a SMALLINT refuses at
//! the first row past 32767. A row refuses exactly when the column's `max` does (`c` positive) or
//! its `min` does (negative), so that one addition is still made, with the same `checked_add`,
//! and `c` is read back from it. Columns are integers of 32 bits or fewer and `c` is within 32
//! bits, so the total stays far under 38 digits.

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::tree_node::Transformed;
use datafusion_common::{Column, DFSchema, Result, ScalarValue, internal_err};
use datafusion_expr::expr::{AggregateFunction, ScalarFunction};
use datafusion_expr::logical_plan::{Aggregate, Projection};
use datafusion_expr::{
    AggregateUDF, Cast, Expr, ExprSchemable, LogicalPlan, Operator, ScalarUDF, lit,
};
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion_optimizer::optimizer::ApplyOrder;
use datafusion_optimizer::{OptimizerConfig, OptimizerRule};

use super::checked::{CheckedAgg, CheckedBinary, Mode};

/// Fewer sums of one column than this become no fewer aggregates.
const MIN_SHARING: usize = 3;

const TOTAL: DataType = DataType::Decimal128(38, 0);

#[derive(Debug)]
pub struct ShiftedSums {
    add: Arc<ScalarUDF>,
    sub: Arc<ScalarUDF>,
    mul: Arc<ScalarUDF>,
}

impl Default for ShiftedSums {
    fn default() -> Self {
        Self {
            add: CheckedBinary::udf(Some(Operator::Plus)),
            sub: CheckedBinary::udf(Some(Operator::Minus)),
            mul: CheckedBinary::udf(Some(Operator::Multiply)),
        }
    }
}

/// A `sum` of a narrow column, or of it plus a constant.
struct Shifted {
    column: Column,
    /// The constant as `checked_add` met it, in the type the row's addition is made in.
    added: Option<ScalarValue>,
}

/// The sum, count and extremes one shared column is read for.
struct Shared {
    column: Column,
    sum: Expr,
    count: Expr,
    max: Option<Expr>,
    min: Option<Expr>,
}

fn unalias(e: &Expr) -> &Expr {
    match e {
        Expr::Alias(a) => unalias(&a.expr),
        e => e,
    }
}

fn narrow_column(e: &Expr, input: &DFSchema) -> Option<(Column, DataType)> {
    let Expr::Column(c) = e else {
        return None;
    };
    let t = e.get_type(input).ok()?;
    matches!(t, DataType::Int8 | DataType::Int16 | DataType::Int32).then(|| (c.clone(), t))
}

/// `e` read as BIGINT, if it is a cast to it.
fn widened(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::Cast(Cast { expr, field }) if *field.data_type() == DataType::Int64 => Some(expr),
        _ => None,
    }
}

/// The two sides of a `checked_add`.
fn added(e: &Expr) -> Option<(&Expr, &Expr)> {
    let Expr::ScalarFunction(ScalarFunction { func, args }) = e else {
        return None;
    };
    match args.as_slice() {
        [l, r] if func.name() == "checked_add" => Some((l, r)),
        _ => None,
    }
}

/// An integer literal within 32 bits, and its type.
fn constant(e: &Expr) -> Option<(ScalarValue, DataType)> {
    let Expr::Literal(v, _) = e else {
        return None;
    };
    let c = match v {
        ScalarValue::Int8(Some(c)) => i64::from(*c),
        ScalarValue::Int16(Some(c)) => i64::from(*c),
        ScalarValue::Int32(Some(c)) => i64::from(*c),
        ScalarValue::Int64(Some(c)) => *c,
        _ => return None,
    };
    (c.unsigned_abs() <= i32::MAX as u64).then(|| (v.clone(), v.data_type()))
}

/// `l + r` as a narrow column and a constant, in either order: `column` reads the column's side in
/// the addition's type, which the constant must share.
fn column_plus(
    l: &Expr,
    r: &Expr,
    column: impl Fn(&Expr) -> Option<(Column, DataType)>,
) -> Option<Shifted> {
    [(l, r), (r, l)].into_iter().find_map(|(x, c)| {
        let (column, at) = column(x)?;
        let (added, t) = constant(c)?;
        (t == at).then_some(Shifted {
            column,
            added: Some(added),
        })
    })
}

fn shifted(e: &Expr, input: &DFSchema) -> Option<Shifted> {
    let Expr::AggregateFunction(AggregateFunction { func, params }) = unalias(e) else {
        return None;
    };
    if func.name() != "checked_sum"
        || params.distinct
        || params.filter.is_some()
        || !params.order_by.is_empty()
        || params.null_treatment.is_some()
    {
        return None;
    }
    let [arg] = params.args.as_slice() else {
        return None;
    };
    if let Some((l, r)) = added(arg) {
        // `CAST(x AS BIGINT) + c`: the constant did not fit the column's type.
        return column_plus(l, r, |x| {
            let (column, _) = narrow_column(widened(x)?, input)?;
            Some((column, DataType::Int64))
        });
    }
    let inner = widened(arg)?;
    if let Some((column, _)) = narrow_column(inner, input) {
        return Some(Shifted {
            column,
            added: None,
        });
    }
    // `CAST(x + c AS BIGINT)`: the addition is made in the column's type.
    let (l, r) = added(inner)?;
    column_plus(l, r, |x| narrow_column(x, input))
}

fn call(func: Arc<AggregateUDF>, arg: Expr) -> Expr {
    Expr::AggregateFunction(AggregateFunction::new_udf(
        func,
        vec![arg],
        false,
        None,
        vec![],
        None,
    ))
}

fn cast(e: Expr, to: DataType) -> Expr {
    Expr::Cast(Cast::new(Box::new(e), to))
}

/// Adds `aggregate` to the inner node under a name of its own, and returns that column.
fn push(aggregates: &mut Vec<Expr>, aggregate: Expr) -> Expr {
    let name = format!("__shifted_{}", aggregates.len());
    aggregates.push(aggregate.alias(&name));
    Expr::Column(Column::new_unqualified(name))
}

impl ShiftedSums {
    /// `sum(column + added)` from the shared aggregates, refusing as the rows would.
    fn value(&self, shared: &Shared, added: &ScalarValue) -> Result<Expr> {
        let negative = *added < ScalarValue::new_zero(&added.data_type())?;
        let extreme = if negative { &shared.min } else { &shared.max };
        let Some(extreme) = extreme else {
            return internal_err!("shifted_sums: no extreme for {added}");
        };
        let at = cast(extreme.clone(), added.data_type());
        let moved = self.add.call(vec![at.clone(), lit(added.clone())]);
        let constant = self.sub.call(vec![cast(moved, TOTAL), cast(at, TOTAL)]);
        let times = self
            .mul
            .call(vec![cast(shared.count.clone(), TOTAL), constant]);
        Ok(self.add.call(vec![shared.sum.clone(), times]))
    }
}

impl OptimizerRule for ShiftedSums {
    fn name(&self) -> &str {
        "shifted_sums"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(a) = &plan else {
            return Ok(Transformed::no(plan));
        };
        // Without keys only: the shape measured, and no grouping sets to keep in step.
        if !a.group_expr.is_empty() {
            return Ok(Transformed::no(plan));
        }
        let found: Vec<Option<Shifted>> = a
            .aggr_expr
            .iter()
            .map(|e| shifted(e, a.input.schema()))
            .collect();
        let shares = |column: &Column| {
            found
                .iter()
                .flatten()
                .filter(|s| s.column == *column)
                .count()
                >= MIN_SHARING
        };
        if !found.iter().flatten().any(|s| shares(&s.column)) {
            return Ok(Transformed::no(plan));
        }

        // The aggregates left, and for each shared column its sum, count and extremes.
        let mut aggregates: Vec<Expr> = vec![];
        let mut shared: Vec<Shared> = vec![];
        let mut outputs = Vec::with_capacity(a.aggr_expr.len());
        for (i, (e, s)) in a.aggr_expr.iter().zip(&found).enumerate() {
            let (qualifier, field) = a.schema.qualified_field(i);
            let value = match s {
                Some(s) if shares(&s.column) => {
                    let column = Expr::Column(s.column.clone());
                    let at = match shared.iter().position(|x| x.column == s.column) {
                        Some(at) => at,
                        None => {
                            let sum = call(
                                CheckedAgg::udaf(Mode::Sum, Some(TOTAL)),
                                cast(column.clone(), DataType::Int64),
                            );
                            shared.push(Shared {
                                column: s.column.clone(),
                                sum: push(&mut aggregates, sum),
                                count: push(&mut aggregates, call(count_udaf(), column.clone())),
                                max: None,
                                min: None,
                            });
                            shared.len() - 1
                        }
                    };
                    let shared = &mut shared[at];
                    match &s.added {
                        None => shared.sum.clone(),
                        Some(added) => {
                            if *added < ScalarValue::new_zero(&added.data_type())? {
                                shared.min.get_or_insert_with(|| {
                                    push(&mut aggregates, call(min_udaf(), column))
                                });
                            } else {
                                shared.max.get_or_insert_with(|| {
                                    push(&mut aggregates, call(max_udaf(), column))
                                });
                            }
                            self.value(shared, added)?
                        }
                    }
                }
                _ => {
                    aggregates.push(e.clone());
                    Expr::Column(Column::from((qualifier, field)))
                }
            };
            outputs.push(value.alias_qualified(qualifier.cloned(), field.name()));
        }
        let inner = Aggregate::try_new(Arc::clone(&a.input), vec![], aggregates)?;
        let projection = Projection::try_new_with_schema(
            outputs,
            Arc::new(LogicalPlan::Aggregate(inner)),
            Arc::clone(&a.schema),
        )?;
        Ok(Transformed::yes(LogicalPlan::Projection(projection)))
    }
}
