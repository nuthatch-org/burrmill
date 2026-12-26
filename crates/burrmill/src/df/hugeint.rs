//! HUGEINT semantics for widened integer sums: `typeof` names them HUGEINT and a narrowing cast
//! past its type reports DuckDB's conversion error. HUGEINT is carried as `Decimal128(38,0)` here,
//! so provenance is what tells it apart from a DECIMAL(38,0).

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, PrimitiveBuilder};
use arrow::datatypes::{
    DataType, Decimal128Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result, ScalarValue, exec_err};
use datafusion_expr::expr::{ScalarFunction, WindowFunctionDefinition};
use datafusion_expr::{
    Cast, ColumnarValue, Expr, ExprSchemable, LogicalPlan, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion_optimizer::AnalyzerRule;

/// Rewrites `typeof` and integer casts of an integer `SUM` now that the checked rule has typed it.
#[derive(Debug, Default)]
pub struct HugeintSemantics;

impl AnalyzerRule for HugeintSemantics {
    fn name(&self) -> &str {
        "hugeint_semantics"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        super::dag::transform_up(plan, |p, _| {
            let schema = super::dag::input_schema(&p);
            let inputs: Vec<LogicalPlan> = p.inputs().into_iter().cloned().collect();
            let inputs: Vec<&LogicalPlan> = inputs.iter().collect();
            let names_matter = matches!(
                p,
                LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_)
            );
            let t = p.map_expressions(|e| {
                super::dag::keeping_name(e, names_matter, |e| {
                    e.transform_up(|e| rewrite(e, &schema, &inputs))
                })
            })?;
            if t.transformed {
                Ok(Transformed::yes(t.data.recompute_schema()?))
            } else {
                Ok(t)
            }
        })
        .map(|t| t.data)
    }
}

fn rewrite(e: Expr, schema: &DFSchema, inputs: &[&LogicalPlan]) -> Result<Transformed<Expr>> {
    let hugeint_arg = |a: &Expr| -> Result<bool> {
        Ok(a.get_type(schema).ok() == Some(DataType::Decimal128(38, 0))
            && hugeint_expr(a, schema, inputs))
    };
    match e {
        Expr::ScalarFunction(f)
            if f.func.name() == "typeof" && f.args.len() == 1 && hugeint_arg(&f.args[0])? =>
        {
            Ok(Transformed::yes(Expr::Literal(
                ScalarValue::Utf8(Some("HUGEINT".into())),
                None,
            )))
        }
        Expr::Cast(Cast { expr, field })
            if field.data_type().is_integer() && hugeint_arg(&expr)? =>
        {
            let udf = Arc::new(ScalarUDF::from(HugeintCast::new(field.data_type().clone())));
            Ok(Transformed::yes(Expr::ScalarFunction(
                ScalarFunction::new_udf(udf, vec![expr.as_ref().clone()]),
            )))
        }
        e => Ok(Transformed::no(e)),
    }
}

/// Whether `e`, typed `Decimal128(38,0)`, is a DuckDB HUGEINT by what produced it.
fn hugeint_expr(e: &Expr, schema: &DFSchema, inputs: &[&LogicalPlan]) -> bool {
    if e.get_type(schema).ok() != Some(DataType::Decimal128(38, 0)) {
        return false;
    }
    match e {
        Expr::Alias(a) => hugeint_expr(&a.expr, schema, inputs),
        Expr::Column(c) => inputs.iter().any(|p| {
            p.schema()
                .maybe_index_of_column(c)
                .is_some_and(|i| hugeint_output(p, i))
        }),
        Expr::AggregateFunction(f) => sum_is_hugeint(f.func.name(), &f.params.args, schema, inputs),
        Expr::WindowFunction(w) => match &w.fun {
            WindowFunctionDefinition::AggregateUDF(f) => {
                sum_is_hugeint(f.name(), &w.params.args, schema, inputs)
            }
            WindowFunctionDefinition::WindowUDF(_) => false,
        },
        Expr::ScalarFunction(f)
            if matches!(
                f.func.name(),
                "checked_add" | "checked_sub" | "checked_mul" | "checked_rem" | "checked_neg"
            ) =>
        {
            f.args.iter().any(|a| hugeint_expr(a, schema, inputs))
        }
        Expr::Negative(x) => hugeint_expr(x, schema, inputs),
        _ => false,
    }
}

fn sum_is_hugeint(name: &str, args: &[Expr], schema: &DFSchema, inputs: &[&LogicalPlan]) -> bool {
    if !matches!(name, "checked_sum" | "sum") {
        return false;
    }
    args.first().is_some_and(|a| {
        a.get_type(schema).is_ok_and(|t| t.is_integer()) || hugeint_expr(a, schema, inputs)
    })
}

/// Whether output column `i` of `p` is a DuckDB HUGEINT by [`hugeint_expr`].
#[recursive::recursive]
fn hugeint_output(p: &LogicalPlan, i: usize) -> bool {
    let produced = |e: Option<&Expr>, input: &LogicalPlan| {
        e.is_some_and(|e| hugeint_expr(e, input.schema(), &[input]))
    };
    match p {
        LogicalPlan::Projection(x) => produced(x.expr.get(i), &x.input),
        LogicalPlan::Aggregate(x) => {
            if x.group_expr
                .iter()
                .any(|g| matches!(g, Expr::GroupingSet(_)))
            {
                return false;
            }
            let g = x.group_expr.len();
            let e = if i < g {
                x.group_expr.get(i)
            } else {
                x.aggr_expr.get(i - g)
            };
            produced(e, &x.input)
        }
        LogicalPlan::Window(x) => {
            let n = x.input.schema().fields().len();
            if i < n {
                hugeint_output(&x.input, i)
            } else {
                produced(x.window_expr.get(i - n), &x.input)
            }
        }
        LogicalPlan::Join(j) => {
            use datafusion_expr::JoinType::*;
            let n = j.left.schema().fields().len();
            match j.join_type {
                RightSemi | RightAnti | RightMark => hugeint_output(&j.right, i),
                Inner | Left | Right | Full if i >= n => hugeint_output(&j.right, i - n),
                _ => hugeint_output(&j.left, i),
            }
        }
        LogicalPlan::Union(u) => u.inputs.iter().any(|x| hugeint_output(x, i)),
        LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Distinct(_)
        | LogicalPlan::Repartition(_) => p.inputs().first().is_some_and(|x| hugeint_output(x, i)),
        _ => false,
    }
}

/// A narrowing cast of a HUGEINT to an integer, refused in DuckDB's conversion error wording.
#[derive(Debug, PartialEq, Eq, Hash)]
struct HugeintCast {
    sig: Signature,
    to: DataType,
}

impl HugeintCast {
    fn new(to: DataType) -> Self {
        Self {
            sig: Signature::any(1, Volatility::Immutable),
            to,
        }
    }
}

impl ScalarUDFImpl for HugeintCast {
    fn name(&self) -> &str {
        "burrmill_hugeint_cast"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(self.to.clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let n = a.len();
        let a = a.as_primitive::<Decimal128Type>();
        let dest = match &self.to {
            DataType::Int8 => "INT8",
            DataType::Int16 => "INT16",
            DataType::Int32 => "INT32",
            DataType::Int64 => "INT64",
            DataType::UInt8 => "UINT8",
            DataType::UInt16 => "UINT16",
            DataType::UInt32 => "UINT32",
            DataType::UInt64 => "UINT64",
            other => return exec_err!("hugeint_cast does not write {other}"),
        };
        macro_rules! ints {
            ($ty:ty, $tyname:ty) => {{
                let mut b = PrimitiveBuilder::<$tyname>::with_capacity(n);
                for i in 0..n {
                    if a.is_null(i) {
                        b.append_null();
                        continue;
                    }
                    let v = a.value(i);
                    match <$ty>::try_from(v) {
                        Ok(v) => b.append_value(v),
                        Err(_) => {
                            return exec_err!(
                                "Conversion Error: Type INT128 with value {v} can't be cast \
                                 because the value is out of range for the destination type {dest}"
                            );
                        }
                    }
                }
                Arc::new(b.finish()) as ArrayRef
            }};
        }
        let out: ArrayRef = match &self.to {
            DataType::Int8 => ints!(i8, Int8Type),
            DataType::Int16 => ints!(i16, Int16Type),
            DataType::Int32 => ints!(i32, Int32Type),
            DataType::Int64 => ints!(i64, Int64Type),
            DataType::UInt8 => ints!(u8, UInt8Type),
            DataType::UInt16 => ints!(u16, UInt16Type),
            DataType::UInt32 => ints!(u32, UInt32Type),
            _ => ints!(u64, UInt64Type),
        };
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}
