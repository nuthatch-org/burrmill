//! `TRY(x)` over an expression that branches (`COALESCE`, `CASE`). A wrapper round one function
//! cannot do it: DataFusion evaluates `coalesce` only as the `CASE` its simplifier makes of it,
//! and an argument's failure has to make the whole `TRY` NULL, not fall through to the next one.
//! So the expression is held here, evaluated over the columns it reads, and where a batch fails,
//! row by row with NULL for each row that fails, as DuckDB's `TRY` gives.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, DataFusionError, Result, ScalarValue, internal_err, plan_err,
};
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::expr::{Case, ScalarFunction};
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{
    Cast, ColumnarValue, EmptyRelation, Expr, ExprSchemable, LogicalPlan, Operator, Projection,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_optimizer::analyzer::AnalyzerRule;

/// Whether `e` holds a branch that [`TryExpr`] is needed for.
pub fn branches(e: &Expr) -> bool {
    e.exists(|e| {
        Ok(match e {
            Expr::Case(_) => true,
            Expr::ScalarFunction(f) => f.func.name() == "coalesce",
            _ => false,
        })
    })
    .unwrap_or(false)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TryExpr {
    sig: Signature,
    /// Over columns `c0`, `c1`, …: the arguments, in order.
    expr: Expr,
    inputs: Vec<DataType>,
    output: DataType,
}

/// `TRY(e)` as a call over the columns `e` reads.
pub fn try_expr(e: &Expr, schema: &DFSchema) -> Result<Expr> {
    let mut refused = None;
    e.apply(|e| {
        // A zero divisor under `%` is left NULL here rather than raised (`guard_zero`), which a
        // branch would then fall through.
        if let Expr::BinaryExpr(b) = e
            && b.op == Operator::Modulo
            && !nonzero(&b.right)
        {
            refused = Some("%");
        }
        if matches!(
            e,
            Expr::ScalarSubquery(_)
                | Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::OuterReferenceColumn(..)
        ) {
            refused = Some("a subquery");
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if let Some(what) = refused {
        return plan_err!("TRY is not supported here around COALESCE or CASE with {what}");
    }

    let mut columns: Vec<Column> = Vec::new();
    let mut inputs = Vec::new();
    let mut seen: HashMap<Column, usize> = HashMap::new();
    let renamed = e
        .clone()
        .transform_up(|e| {
            Ok(match e {
                Expr::Column(c) => {
                    let i = match seen.get(&c) {
                        Some(i) => *i,
                        None => {
                            inputs.push(Expr::Column(c.clone()).get_type(schema)?);
                            columns.push(c.clone());
                            seen.insert(c, columns.len() - 1);
                            columns.len() - 1
                        }
                    };
                    Transformed::yes(Expr::Column(Column::new_unqualified(format!("c{i}"))))
                }
                // Within the `TRY` a failure is NULL for the row, so the division may raise.
                Expr::ScalarFunction(f) => match super::dialect::unguarded_intdiv(&f.func) {
                    Some(func) => Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(
                        func, f.args,
                    ))),
                    None => Transformed::no(Expr::ScalarFunction(f)),
                },
                e => Transformed::no(e),
            })
        })?
        .data;
    let inner = input_schema(&inputs)?;
    let output = renamed.get_type(&inner)?;
    // The physical planner takes `COALESCE` only as a `CASE`.
    let expr = renamed
        .transform_up(|e| {
            let Expr::ScalarFunction(f) = &e else {
                return Ok(Transformed::no(e));
            };
            if f.func.name() != "coalesce" {
                return Ok(Transformed::no(e));
            }
            let to = e.get_type(&inner)?;
            let mut args = f
                .args
                .iter()
                .map(|a| {
                    Ok(if a.get_type(&inner)? == to {
                        a.clone()
                    } else {
                        Expr::Cast(Cast::new(Box::new(a.clone()), to.clone()))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let Some(last) = args.pop() else {
                return Ok(Transformed::no(e));
            };
            if args.is_empty() {
                return Ok(Transformed::yes(last));
            }
            let when_then = args
                .into_iter()
                .map(|a| (Box::new(a.clone().is_not_null()), Box::new(a)))
                .collect();
            Ok(Transformed::yes(Expr::Case(Case::new(
                None,
                when_then,
                Some(Box::new(last)),
            ))))
        })?
        .data;
    let expr = as_planned(super::rule::checked_within(expr, &inner)?, &inner)?;
    let f = ScalarUDF::from(TryExpr {
        sig: Signature::user_defined(Volatility::Immutable),
        expr,
        inputs,
        output,
    });
    Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(f),
        columns.into_iter().map(Expr::Column).collect(),
    )))
}

/// `e` with the casts the later rules rewrite, which do not see into a call: text to DECIMAL
/// ([`super::fastcast`]) and DECIMAL to DOUBLE ([`super::doubles`]) as DuckDB has them.
fn as_planned(e: Expr, schema: &DFSchema) -> Result<Expr> {
    let input = LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: false,
        schema: Arc::new(schema.clone()),
    });
    let plan = LogicalPlan::Projection(Projection::try_new(vec![e], Arc::new(input))?);
    let options = ConfigOptions::default();
    let plan = super::fastcast::FastTextCasts.analyze(plan, &options)?;
    let plan = super::doubles::DuckDoubles::default().analyze(plan, &options)?;
    match plan.expressions().pop() {
        Some(e) => Ok(e),
        None => internal_err!("TRY lost its expression"),
    }
}

/// A divisor written as a number that is not zero, `guard_zero`'s `nullif` round it or not.
fn nonzero(e: &Expr) -> bool {
    match e {
        Expr::Literal(v, _) => {
            !v.is_null() && ScalarValue::new_zero(&v.data_type()).is_ok_and(|zero| *v != zero)
        }
        Expr::ScalarFunction(f) if f.func.name() == "nullif" => f.args.first().is_some_and(nonzero),
        Expr::Cast(c) => nonzero(&c.expr),
        _ => false,
    }
}

fn input_schema(inputs: &[DataType]) -> Result<DFSchema> {
    let fields: Vec<Field> = inputs
        .iter()
        .enumerate()
        .map(|(i, t)| Field::new(format!("c{i}"), t.clone(), true))
        .collect();
    DFSchema::try_from(Schema::new(fields))
}

/// Whether `e` is the data's failure, which `TRY` answers with NULL, and not the engine's.
fn of_the_row(e: &DataFusionError) -> bool {
    !matches!(
        e.find_root(),
        DataFusionError::Internal(_)
            | DataFusionError::NotImplemented(_)
            | DataFusionError::Plan(_)
            | DataFusionError::ResourcesExhausted(_)
    )
}

impl ScalarUDFImpl for TryExpr {
    fn name(&self) -> &str {
        "burrmill_try"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, _args: &[DataType]) -> Result<Vec<DataType>> {
        Ok(self.inputs.clone())
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(self.output.clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let schema = input_schema(&self.inputs)?;
        let physical = datafusion_physical_expr::create_physical_expr(
            &self.expr,
            &schema,
            &ExecutionProps::new(),
            &PhysicalPlanningContext::default(),
        )?;
        let n = args.number_rows;
        let columns = args
            .args
            .iter()
            .map(|a| a.to_array(n))
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new_with_options(
            Arc::new(schema.as_arrow().clone()),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )?;
        let run = |b: &RecordBatch| physical.evaluate(b)?.into_array(b.num_rows());
        match run(&batch) {
            Ok(v) => return Ok(ColumnarValue::Array(v)),
            Err(e) if !of_the_row(&e) || n == 0 => return Err(e),
            Err(_) => {}
        }
        let rows = (0..n)
            .map(|i| match run(&batch.slice(i, 1)) {
                Err(e) if of_the_row(&e) => Ok(new_null_array(&self.output, 1)),
                r => r,
            })
            .collect::<Result<Vec<ArrayRef>>>()?;
        let refs: Vec<&dyn Array> = rows.iter().map(|r| r.as_ref()).collect();
        Ok(ColumnarValue::Array(arrow::compute::concat(&refs)?))
    }
}
