//! `NullableSubqueries`: a scalar subquery is NULL when it finds no row.
//!
//! DataFusion 55 takes a scalar subquery's nullability from its column, so over a non-nullable one
//! `coalesce((SELECT true FROM t WHERE …), false)` is typed non-nullable and simplified to the bare
//! subquery, which then returns NULL for an empty `t`. Each such subquery is wrapped in
//! `maybe_null`, an identity typed nullable.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, DFSchema, Result, plan_err};
use datafusion_expr::expr::{GroupingSet, ScalarFunction};
use datafusion_expr::logical_plan::Aggregate;
use datafusion_expr::{
    ColumnarValue, Expr, LogicalPlan, LogicalPlanBuilder, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility, lit,
};
use datafusion_optimizer::analyzer::AnalyzerRule;

#[derive(Debug)]
pub struct NullableSubqueries(Arc<ScalarUDF>);

impl Default for NullableSubqueries {
    fn default() -> Self {
        Self(Arc::new(ScalarUDF::from(MaybeNull(
            Signature::variadic_any(Volatility::Immutable),
        ))))
    }
}

impl NullableSubqueries {
    /// The `maybe_null` function.
    pub(super) fn udf(&self) -> Arc<ScalarUDF> {
        Arc::clone(&self.0)
    }
}

impl AnalyzerRule for NullableSubqueries {
    fn name(&self) -> &str {
        "nullable_subqueries"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        super::dag::transform_up(plan, |p, _| {
            let before = Arc::clone(p.schema());
            let projection = matches!(p, LogicalPlan::Projection(_));
            let t = p.map_expressions(|e| {
                if !e.exists(|x| Ok(matches!(x, Expr::ScalarSubquery(_))))? {
                    return Ok(Transformed::no(e));
                }
                let name = e.schema_name().to_string();
                let t = e.transform_up(|x| match x {
                    Expr::ScalarSubquery(ref q) if !q.subquery.schema().field(0).is_nullable() => {
                        Ok(Transformed::yes(Expr::ScalarFunction(
                            ScalarFunction::new_udf(Arc::clone(&self.0), vec![x]),
                        )))
                    }
                    x => Ok(Transformed::no(x)),
                })?;
                Ok(if projection && t.transformed {
                    t.map_data(|e| e.alias_if_changed(name))?
                } else {
                    t
                })
            })?;
            if !t.transformed {
                return Ok(t);
            }
            t.map_data(|p| renamed(p.recompute_schema()?, &before))
        })
        .map(|t| t.data)
    }
}

/// `NullableGroupingSets`: a ROLLUP, CUBE or GROUPING SETS keys are NULL in the sets that leave them out.
///
/// DataFusion keeps the equivalences of the aggregate's input (`a.x = b.y` of a join) across it,
/// so `ORDER BY x, y` over `GROUP BY ROLLUP (x, y)` was planned as `ORDER BY y` and the rows with
/// `x` NULL and `y` NULL sorted among those with both set. Each key column is read through
/// `maybe_null`, in a projection under the aggregate, which an equivalence does not pass.
#[derive(Debug)]
pub struct NullableGroupingSets(Arc<ScalarUDF>);

impl Default for NullableGroupingSets {
    fn default() -> Self {
        Self(NullableSubqueries::default().udf())
    }
}

impl AnalyzerRule for NullableGroupingSets {
    fn name(&self) -> &str {
        "nullable_grouping_sets"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        super::dag::transform_up(plan, |p, _| {
            let LogicalPlan::Aggregate(a) = &p else {
                return Ok(Transformed::no(p));
            };
            let sets: Vec<&Expr> = a
                .group_expr
                .iter()
                .filter_map(|e| match e {
                    Expr::GroupingSet(s) => Some(s),
                    _ => None,
                })
                .flat_map(|s| match s {
                    GroupingSet::Rollup(es) | GroupingSet::Cube(es) => es.iter().collect(),
                    GroupingSet::GroupingSets(ss) => ss.iter().flatten().collect::<Vec<_>>(),
                })
                .collect();
            let keys: Vec<&Column> = sets
                .into_iter()
                .filter_map(|e| match e {
                    Expr::Column(c) => Some(c),
                    _ => None,
                })
                .collect();
            if keys.is_empty() {
                return Ok(Transformed::no(p));
            }
            let columns = a.input.schema().columns();
            let wrapped = |c: &Column| keys.iter().any(|k| input_column(a, k).as_ref() == Some(c));
            if !columns.iter().any(wrapped) {
                return Ok(Transformed::no(p));
            }
            // Each takes its position as a second argument: two keys an equivalence holds equal
            // are then two expressions, not one that DataFusion reads the same through both.
            let exprs = columns.iter().enumerate().map(|(i, c)| {
                if wrapped(c) {
                    Expr::ScalarFunction(ScalarFunction::new_udf(
                        Arc::clone(&self.0),
                        vec![Expr::Column(c.clone()), lit(i as i64)],
                    ))
                    .alias_qualified(c.relation.clone(), c.name.clone())
                } else {
                    Expr::Column(c.clone())
                }
            });
            let input = LogicalPlanBuilder::from(Arc::clone(&a.input))
                .project(exprs.collect::<Vec<_>>())?
                .build()?;
            Ok(Transformed::yes(LogicalPlan::Aggregate(
                Aggregate::try_new(Arc::new(input), a.group_expr.clone(), a.aggr_expr.clone())?,
            )))
        })
        .map(|t| t.data)
    }
}

/// The column of `a`'s input that `key` names.
fn input_column(a: &Aggregate, key: &Column) -> Option<Column> {
    a.input
        .schema()
        .qualified_field_from_column(key)
        .ok()
        .map(|(q, f)| Column::new(q.cloned(), f.name()))
}

/// `p` under the column names it had before, which an aggregate or window over a wrapped subquery
/// changes, and its parent reads.
pub(super) fn renamed(p: LogicalPlan, before: &DFSchema) -> Result<LogicalPlan> {
    if p.schema()
        .iter()
        .map(|(_, f)| f.name())
        .eq(before.iter().map(|(_, f)| f.name()))
    {
        return Ok(p);
    }
    let names = p
        .schema()
        .columns()
        .into_iter()
        .zip(before.iter())
        .map(|(c, (q, f))| Expr::Column(c).alias_qualified(q.cloned(), f.name()));
    LogicalPlanBuilder::from(p)
        .project(names.collect::<Vec<_>>())?
        .build()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MaybeNull(Signature);

impl ScalarUDFImpl for MaybeNull {
    fn name(&self) -> &str {
        "maybe_null"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [t, ..] => Ok(t.clone()),
            _ => plan_err!("maybe_null takes an argument"),
        }
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            args.arg_fields[0].data_type().clone(),
            true,
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(args.args.into_iter().next().expect("one argument"))
    }
}
