//! Deterministic mode (#340), off by default: the same statement over the same rows answers the same
//! bytes at any thread count and over any split of the rows into segments. Ties are broken by every
//! column, so a row order the statement leaves open is canonical; an aggregate that cannot be made
//! independent of the order rows arrive in is refused by name; and the answer's batches are cut to
//! one size. SUM and AVG over DOUBLE are already exact whatever the partitioning (#77).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, plan_err};
use datafusion_expr::expr::{ScalarFunction, Sort, WindowFunction};
use datafusion_expr::logical_plan::{
    Distinct, Filter, Limit, Projection, Sort as SortPlan, SubqueryAlias,
};
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, Volatility, WindowFrameUnits};
use datafusion_optimizer::AnalyzerRule;

/// Whether an engine's statements are held to deterministic mode, read as each is planned.
pub type Flag = Arc<AtomicBool>;

/// Rows per batch of a deterministic answer: the cut is the rows', not the plan's.
pub const BATCH_ROWS: usize = 8_192;

/// Aggregates whose floating answer depends on the order partial states are merged.
const FLOAT_ORDERED: &[&str] = &[
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "var",
    "var_pop",
    "var_samp",
    "var_population",
    "var_sample",
    "variance",
    "corr",
    "covar",
    "covar_pop",
    "covar_samp",
    "regr_slope",
    "regr_intercept",
    "regr_r2",
    "regr_avgx",
    "regr_avgy",
    "regr_sxx",
    "regr_syy",
    "regr_sxy",
];

/// Sketches whose answer depends on the order values were inserted.
const SKETCHES: &[&str] = &[
    "approx_percentile_cont",
    "approx_percentile_cont_with_weight",
    "approx_median",
];

/// Aggregates whose answer is the order rows arrive in; their arguments break ties.
const ORDERED_AGGREGATES: &[&str] = &[
    "array_agg",
    "string_agg",
    "first_value",
    "last_value",
    "nth_value",
    "burrmill_last_non_null",
];

/// Window functions that read the row order but not the frame.
const ROW_WINDOWS: &[&str] = &["row_number", "lag", "lead", "ntile"];

/// Window functions that read the frame's first, last or nth row.
const VALUE_WINDOWS: &[&str] = &["first_value", "last_value", "nth_value"];

/// What changes from one run to the next whatever the rows.
const CLOCKS: &[&str] = &[
    "now",
    "current_date",
    "current_time",
    "current_timestamp",
    "today",
];

#[derive(Debug)]
pub struct Deterministic(pub Flag);

impl AnalyzerRule for Deterministic {
    fn name(&self) -> &str {
        "deterministic"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        if !self.0.load(Ordering::Relaxed) || !answers_rows(&plan) {
            return Ok(plan);
        }
        let plan = plan
            .transform_up_with_subqueries(|p| {
                if let LogicalPlan::Limit(l) = &p {
                    limit_reads_every_branch(&l.input)?;
                }
                let schema = input_schema(&p);
                let t = p.map_expressions(|e| {
                    let name = e.schema_name().to_string();
                    let t = e.transform_up(|e| expr(e, &schema))?;
                    if t.transformed && t.data.schema_name().to_string() != name {
                        Ok(Transformed::yes(t.data.alias(name)))
                    } else {
                        Ok(t)
                    }
                })?;
                let t = t
                    .transform_data(limit_ordered)?
                    .transform_data(distinct_on_ordered)?;
                if t.transformed {
                    Ok(Transformed::yes(t.data.recompute_schema()?))
                } else {
                    Ok(t)
                }
            })?
            .data;
        Ok(totally_ordered(plan)?.0)
    }
}

fn answers_rows(plan: &LogicalPlan) -> bool {
    !matches!(
        plan,
        LogicalPlan::Explain(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Dml(_)
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::DescribeTable(_)
    )
}

fn input_schema(p: &LogicalPlan) -> DFSchema {
    let mut schema = DFSchema::empty();
    for i in p.inputs() {
        schema.merge(i.schema());
    }
    schema
}

/// Every column of `schema` as a sort key, ascending with NULLs first, past those already in
/// `keys`.
fn ties_broken(mut keys: Vec<Sort>, schema: &DFSchema) -> Vec<Sort> {
    for (q, f) in schema.iter() {
        let c = Expr::Column(Column::from((q, f.as_ref())));
        if !keys.iter().any(|k| k.expr == c) {
            keys.push(Sort::new(c, true, true));
        }
    }
    keys
}

fn expr(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    match e {
        Expr::AggregateFunction(mut a) => {
            let name = a.func.name().to_string();
            let float_in = || {
                a.params
                    .args
                    .iter()
                    .any(|x| x.get_type(schema).is_ok_and(|t| t.is_floating()))
            };
            if FLOAT_ORDERED.contains(&name.as_str()) && float_in() {
                return plan_err!(
                    "deterministic mode: {name} over a float depends on the order rows are \
                     merged; refused"
                );
            }
            if SKETCHES.contains(&name.as_str()) {
                return plan_err!(
                    "deterministic mode: {name} depends on the order values arrive; \
                     quantile_cont or median is exact"
                );
            }
            if !ORDERED_AGGREGATES.contains(&name.as_str()) {
                return Ok(Transformed::no(Expr::AggregateFunction(a)));
            }
            let args: Vec<Expr> = a
                .params
                .args
                .iter()
                .filter(|x| !matches!(x, Expr::Literal(..)))
                .cloned()
                .collect();
            let mut keys = std::mem::take(&mut a.params.order_by);
            let before = keys.len();
            for x in args {
                if !keys.iter().any(|k| k.expr == x) {
                    keys.push(Sort::new(x, true, true));
                }
            }
            let changed = keys.len() != before;
            a.params.order_by = keys;
            Ok(if changed {
                Transformed::yes(Expr::AggregateFunction(a))
            } else {
                Transformed::no(Expr::AggregateFunction(a))
            })
        }
        Expr::WindowFunction(w) => window(*w, schema),
        Expr::ScalarFunction(ScalarFunction { ref func, .. }) => {
            // `error` is volatile so nothing folds it away, and it fails the same way every time.
            let volatile =
                func.signature().volatility == Volatility::Volatile && func.name() != "error";
            if volatile || CLOCKS.contains(&func.name()) {
                return plan_err!(
                    "deterministic mode: {} answers differently each time it runs",
                    func.name()
                );
            }
            Ok(Transformed::no(e))
        }
        e => Ok(Transformed::no(e)),
    }
}

fn window(mut w: WindowFunction, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let name = w.fun.name().to_string();
    let rows = w.params.window_frame.units == WindowFrameUnits::Rows;
    if let datafusion_expr::WindowFunctionDefinition::AggregateUDF(f) = &w.fun {
        let float_in = w
            .params
            .args
            .iter()
            .any(|x| x.get_type(schema).is_ok_and(|t| t.is_floating()));
        if (FLOAT_ORDERED.contains(&f.name()) && float_in) || SKETCHES.contains(&f.name()) {
            return plan_err!("deterministic mode: {name} depends on the order rows arrive");
        }
    }
    let by_rows = ROW_WINDOWS.contains(&name.as_str());
    let by_value = VALUE_WINDOWS.contains(&name.as_str());
    if by_value && !rows {
        return plan_err!(
            "deterministic mode: {name} over a peer frame picks among tied rows; write a ROWS \
             frame"
        );
    }
    // A ROWS frame counts rows, so which tied row is in it depends on their order; RANGE and
    // GROUPS frames take whole peer groups and do not.
    if !(by_rows || rows) {
        return Ok(Transformed::no(Expr::WindowFunction(Box::new(w))));
    }
    let before = w.params.order_by.len();
    w.params.order_by = ties_broken(std::mem::take(&mut w.params.order_by), schema);
    let changed = w.params.order_by.len() != before;
    let e = Expr::WindowFunction(Box::new(w));
    Ok(if changed {
        Transformed::yes(e)
    } else {
        Transformed::no(e)
    })
}

/// A LIMIT over a UNION may stop before it reads every branch, and how soon depends on how many
/// partitions read at once, so a branch that can fail is reached at some thread counts and not
/// others. A subquery is part of the branch: `id IN (SELECT CAST(big AS INT) ...)` builds the
/// cast before the LIMIT can stop that branch, and at eight threads the cast failed on one run
/// in twenty and answered on the rest. A statement whose UNION branch holds an expression that
/// can fail on a value of the rows, in the branch or in a subquery of it, is refused at every
/// thread count rather than answered at some: a cast that can narrow or parse (to DECIMAL, a
/// narrower integer, DATE, ...) or exact integer or DECIMAL arithmetic. A cast that widens cannot
/// fail and is spared, as is float arithmetic.
fn limit_reads_every_branch(input: &LogicalPlan) -> Result<()> {
    fn can_fail(p: &LogicalPlan) -> Result<bool> {
        let mut found = false;
        // `apply` does not enter a subquery. The cast in `IN (SELECT CAST(...))` is one.
        p.apply_with_subqueries(|n| {
            let schema = input_schema(n);
            n.apply_expressions(|e| {
                found |= e.exists(|x| Ok(expr_can_fail(x, &schema)))?;
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(found)
    }
    input.apply(|n| {
        if let LogicalPlan::Union(u) = n {
            for branch in &u.inputs {
                if can_fail(branch)? {
                    return plan_err!(
                        "deterministic mode: a LIMIT over a UNION may not read a branch with a \
                         cast that can fail (to DECIMAL, a narrower integer, DATE, ...) or exact \
                         integer or DECIMAL arithmetic that can overflow or divide by zero, so \
                         whether it fails depends on the thread count; refused"
                    );
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

/// Functions the arithmetic and cast rewrites leave in a plan that fail on a value of the rows:
/// exact integer and DECIMAL arithmetic past its width or by zero, and the casts that parse text
/// or check a range.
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
];

/// Whether evaluating `e` itself can fail on some value of its input.
fn expr_can_fail(e: &Expr, schema: &DFSchema) -> bool {
    match e {
        Expr::Cast(c) => match c.expr.get_type(schema) {
            Ok(from) => !cast_cannot_fail(&from, c.field.data_type()),
            Err(_) => true,
        },
        Expr::ScalarFunction(f) => FALLIBLE.contains(&f.func.name()),
        _ => false,
    }
}

/// The digits a whole number of type `t` can hold, or None for a type that is not one.
fn integer_digits(t: &DataType) -> Option<i8> {
    Some(match t {
        DataType::Int8 | DataType::UInt8 => 3,
        DataType::Int16 | DataType::UInt16 => 5,
        DataType::Int32 | DataType::UInt32 => 10,
        DataType::Int64 => 19,
        DataType::UInt64 => 20,
        _ => return None,
    })
}

/// A cast that keeps every value of `from`: the same type, an integer to a wider one or to a
/// float, a float to a wider float, any number to text, or an integer to a DECIMAL with room for
/// its digits.
fn cast_cannot_fail(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    let signed = |t: &DataType| matches!(t, Int8 | Int16 | Int32 | Int64);
    let bits = |t: &DataType| match t {
        Int8 | UInt8 => 8,
        Int16 | UInt16 => 16,
        Int32 | UInt32 => 32,
        _ => 64,
    };
    if from == to {
        return true;
    }
    match (from, to) {
        (_, Float64) if integer_digits(from).is_some() || *from == Float32 => true,
        (_, Float32) if integer_digits(from).is_some() => true,
        (_, Utf8 | LargeUtf8 | Utf8View) => {
            integer_digits(from).is_some() || from.is_floating() || *from == Boolean
        }
        (_, Decimal128(p, s) | Decimal256(p, s)) => {
            integer_digits(from).is_some_and(|d| i16::from(*p) - i16::from(*s) >= i16::from(d))
        }
        _ if integer_digits(to).is_some() && integer_digits(from).is_some() => {
            match (signed(from), signed(to)) {
                (true, true) | (false, false) => bits(to) >= bits(from),
                (false, true) => bits(to) > bits(from),
                (true, false) => false,
            }
        }
        _ => false,
    }
}

/// A LIMIT keeps the rows a total order puts first: its input [`totally_ordered`].
fn limit_ordered(p: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Limit(Limit { skip, fetch, input }) = p else {
        return Ok(Transformed::no(p));
    };
    let input = Arc::unwrap_or_clone(input);
    let (input, changed) = totally_ordered(input)?;
    let p = LogicalPlan::Limit(Limit {
        skip,
        fetch,
        input: Arc::new(input),
    });
    Ok(if changed {
        Transformed::yes(p)
    } else {
        Transformed::no(p)
    })
}

/// DISTINCT ON keeps the first row of each group in its ORDER BY's order, and hands the groups
/// over in that order. Ties are broken by every column of the input, so that the row kept is one
/// row; with no ORDER BY, the order is the ON keys' and then every column's.
fn distinct_on_ordered(p: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Distinct(Distinct::On(mut d)) = p else {
        return Ok(Transformed::no(p));
    };
    let before = d.sort_expr.as_ref().map(Vec::len);
    // The keys lead the order, as DataFusion requires of a written ORDER BY.
    let keys = d.sort_expr.take().unwrap_or_else(|| {
        let key = |e: &Expr| Sort::new(e.clone(), true, true);
        d.on_expr.iter().map(key).collect()
    });
    let keys = ties_broken(keys, d.input.schema());
    let changed = before != Some(keys.len());
    d.sort_expr = Some(keys);
    let p = LogicalPlan::Distinct(Distinct::On(d));
    Ok(if changed {
        Transformed::yes(p)
    } else {
        Transformed::no(p)
    })
}

/// `p` in a total order. The order it already has picks and places the rows: determinism only
/// breaks its ties, by every column of what is sorted, the keys the statement did not select
/// among them. A LIMIT or a DISTINCT ON was ordered on the way up. Where `p` has no order, it
/// is sorted by every column.
fn totally_ordered(p: LogicalPlan) -> Result<(LogicalPlan, bool)> {
    match p {
        LogicalPlan::Sort(s) => {
            let before = s.expr.len();
            let expr = ties_broken(s.expr, s.input.schema());
            let changed = expr.len() != before;
            Ok((
                LogicalPlan::Sort(SortPlan {
                    expr,
                    input: s.input,
                    fetch: s.fetch,
                }),
                changed,
            ))
        }
        LogicalPlan::Limit(_) | LogicalPlan::Distinct(Distinct::On(_)) => Ok((p, false)),
        p if only_renames_an_order(&p) => {
            let t = p.map_children(|c| {
                let (c, changed) = totally_ordered(c)?;
                Ok(if changed {
                    Transformed::yes(c)
                } else {
                    Transformed::no(c)
                })
            })?;
            if t.transformed {
                Ok((t.data.recompute_schema()?, true))
            } else {
                Ok((t.data, false))
            }
        }
        // A filter, or a projection over a LIMIT: DataFusion may split these across threads and
        // hand the rows back in any order, so the order's keys are carried up and sorted by.
        other => {
            if let Some((plan, keys)) = with_keys(&other)? {
                let columns = columns(plan.schema())
                    .take(other.schema().fields().len())
                    .collect::<Vec<_>>();
                let sorted = sort(plan, keys);
                return Ok((project(columns, sorted)?, true));
            }
            let expr = ties_broken(Vec::new(), other.schema());
            if expr.is_empty() {
                return Ok((other, false));
            }
            Ok((sort(other, expr), true))
        }
    }
}

/// Whether `p` is a sort or a DISTINCT ON under nothing but projections and aliases, which the
/// planner keeps in that order.
fn only_renames_an_order(p: &LogicalPlan) -> bool {
    match p {
        LogicalPlan::Sort(_) | LogicalPlan::Distinct(Distinct::On(_)) => true,
        LogicalPlan::Projection(x) => only_renames_an_order(&x.input),
        LogicalPlan::SubqueryAlias(x) => only_renames_an_order(&x.input),
        _ => false,
    }
}

/// The rows of `p` with the keys of its order as further columns after its own, and the sort by
/// them. None where `p` has no order, or a DISTINCT ON gives it, whose keys may be gone.
fn with_keys(p: &LogicalPlan) -> Result<Option<(LogicalPlan, Vec<Sort>)>> {
    Ok(Some(match p {
        LogicalPlan::Sort(s) if s.fetch.is_none() => {
            let by = ties_broken(s.expr.clone(), s.input.schema());
            let mut exprs: Vec<Expr> = columns(s.input.schema()).collect();
            let mut keys = Vec::with_capacity(by.len());
            for k in by {
                // Never twice the same: an inner order's name may still be in scope.
                static NAMES: AtomicU64 = AtomicU64::new(0);
                let name = format!("__burrmill_order{}", NAMES.fetch_add(1, Ordering::Relaxed));
                exprs.push(k.expr.alias(&name));
                let key = Expr::Column(Column::new_unqualified(name));
                keys.push(Sort::new(key, k.asc, k.nulls_first));
            }
            (
                project(exprs, Arc::unwrap_or_clone(Arc::clone(&s.input)))?,
                keys,
            )
        }
        LogicalPlan::Limit(l) => {
            let Some((input, keys)) = with_keys(&l.input)? else {
                return Ok(None);
            };
            let limit = LogicalPlan::Limit(Limit {
                skip: l.skip.clone(),
                fetch: l.fetch.clone(),
                input: Arc::new(sort(input, keys.clone())),
            });
            (limit, keys)
        }
        LogicalPlan::Filter(f) => {
            let Some((input, keys)) = with_keys(&f.input)? else {
                return Ok(None);
            };
            let filter = Filter::try_new(f.predicate.clone(), Arc::new(input))?;
            (LogicalPlan::Filter(filter), keys)
        }
        LogicalPlan::Projection(x) => {
            let Some((input, mut keys)) = with_keys(&x.input)? else {
                return Ok(None);
            };
            let mut exprs = x.expr.clone();
            for k in &mut keys {
                let c = column_named(input.schema(), &k.expr)?;
                exprs.push(c.clone());
                k.expr = c;
            }
            (project(exprs, input)?, keys)
        }
        LogicalPlan::SubqueryAlias(a) => {
            let Some((input, mut keys)) = with_keys(&a.input)? else {
                return Ok(None);
            };
            let alias = SubqueryAlias::try_new(Arc::new(input), a.alias.clone())?;
            for k in &mut keys {
                k.expr = column_named(&alias.schema, &k.expr)?;
            }
            (LogicalPlan::SubqueryAlias(alias), keys)
        }
        _ => return Ok(None),
    }))
}

fn columns(schema: &DFSchema) -> impl Iterator<Item = Expr> {
    schema
        .iter()
        .map(|(q, f)| Expr::Column(Column::from((q, f.as_ref()))))
}

/// The column of `schema` with the name of the column `key`, under whatever qualifier.
fn column_named(schema: &DFSchema, key: &Expr) -> Result<Expr> {
    let name = key.schema_name().to_string();
    let name = name.rsplit('.').next().unwrap_or_default();
    let (q, f) = schema.qualified_field_with_unqualified_name(name)?;
    Ok(Expr::Column(Column::from((q, f.as_ref()))))
}

fn project(exprs: Vec<Expr>, input: LogicalPlan) -> Result<LogicalPlan> {
    Ok(LogicalPlan::Projection(Projection::try_new(
        exprs,
        Arc::new(input),
    )?))
}

fn sort(input: LogicalPlan, expr: Vec<Sort>) -> LogicalPlan {
    LogicalPlan::Sort(SortPlan {
        expr,
        input: Arc::new(input),
        fetch: None,
    })
}

/// `batches` as a deterministic answer is handed over: concatenated, cut every [`BATCH_ROWS`]
/// rows, and each view column's buffers rewritten so its bytes follow from its values alone.
pub fn canonical(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
    let all = arrow::compute::concat_batches(schema, batches)?;
    let starts = (0..all.num_rows().max(1)).step_by(BATCH_ROWS);
    starts
        .map(|at| {
            let n = BATCH_ROWS.min(all.num_rows() - at);
            let cols = all
                .slice(at, n)
                .columns()
                .iter()
                .map(compact)
                .collect::<Result<Vec<_>>>()?;
            Ok(RecordBatch::try_new_with_options(
                Arc::clone(schema),
                cols,
                &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(n)),
            )?)
        })
        .collect()
}

/// An array whose bytes follow from its values alone. What sits under a NULL is whatever the plan
/// left there, a view array's buffers are however they were filled, and -0.0 and each NaN equal
/// their canonical twin in SQL, so which of them a tie kept is the plan's choice. Nested children
/// likewise; the IPC writer already trims any other array to the rows of its slice.
fn compact(a: &ArrayRef) -> Result<ArrayRef> {
    use arrow::array::{GenericListArray, OffsetSizeTrait, StructArray};
    fn list<O: OffsetSizeTrait>(a: &ArrayRef) -> Result<ArrayRef> {
        let l = a.as_list::<O>();
        let (field, offsets, values, nulls) = l.clone().into_parts();
        let first = offsets[0].as_usize();
        let last = offsets[offsets.len() - 1].as_usize();
        let rebased = arrow::buffer::OffsetBuffer::new(
            offsets
                .iter()
                .map(|o| O::usize_as(o.as_usize() - first))
                .collect(),
        );
        let values = compact(&values.slice(first, last - first))?;
        Ok(Arc::new(GenericListArray::<O>::try_new(
            field, rebased, values, nulls,
        )?))
    }
    let a = match a.logical_null_count() {
        0 if a.nulls().is_some() => {
            arrow::array::make_array(a.to_data().into_builder().nulls(None).build()?)
        }
        0 => Arc::clone(a),
        _ => {
            let valid = arrow::compute::is_not_null(a)?;
            let blank = arrow::array::new_null_array(a.data_type(), a.len());
            arrow::compute::kernels::zip::zip(&valid, a, &blank)?
        }
    };
    Ok(match a.data_type() {
        DataType::Utf8View => Arc::new(a.as_string_view().gc()),
        DataType::BinaryView => Arc::new(a.as_binary_view().gc()),
        DataType::Float64 => Arc::new(
            a.as_primitive::<arrow::datatypes::Float64Type>()
                .unary::<_, arrow::datatypes::Float64Type>(|v| {
                    if v == 0.0 {
                        0.0
                    } else if v.is_nan() {
                        f64::NAN
                    } else {
                        v
                    }
                }),
        ),
        DataType::Float32 => Arc::new(
            a.as_primitive::<arrow::datatypes::Float32Type>()
                .unary::<_, arrow::datatypes::Float32Type>(|v| {
                    if v == 0.0 {
                        0.0
                    } else if v.is_nan() {
                        f32::NAN
                    } else {
                        v
                    }
                }),
        ),
        DataType::List(_) => list::<i32>(&a)?,
        DataType::LargeList(_) => list::<i64>(&a)?,
        DataType::Struct(_) => {
            let s = a.as_struct();
            let cols = s
                .columns()
                .iter()
                .map(compact)
                .collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new(
                s.fields().clone(),
                cols,
                s.nulls().cloned(),
            )?)
        }
        _ => a,
    })
}
