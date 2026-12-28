//! `GroupDim`: an aggregate over inner joins to dimension tables groups the fact side by its join
//! key first, joins the dimensions to those rows, then finishes with a compensating aggregate.
//!
//! TPC-H Q10 groups returned `lineitem` rows joined to a quarter's `orders` by every `customer`
//! column its `GROUP BY` reads and `nation`'s name: 1.15M rows hash into 381K groups before the
//! partial aggregate runs. The `customer` and `nation` strings ride along through repartition and
//! the partial aggregate's output (#433). Aggregating by `o_custkey` on the `orders` and `lineitem`
//! side first keeps the wide dimensions out of that work.
//!
//! Only exact aggregates that combine with sums of themselves: `checked_sum`, `checked_avg` through
//! its sum and count, `count`, `min`, `max`. Never float sums or `DISTINCT`. A dimension whose scan
//! holds a selective filter of its own, as TPC-H Q3's `customer` does, is left alone.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, NullEquality, Result, plan_err};
use datafusion_expr::expr::{AggregateFunction, AggregateFunctionParams};
use datafusion_expr::logical_plan::{
    Aggregate, Filter, Join, JoinConstraint, Projection, SubqueryAlias,
};
use datafusion_expr::utils::{conjunction, expr_to_columns, split_conjunction_owned};
use datafusion_expr::{Expr, JoinType, LogicalPlan};
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion_optimizer::optimizer::ApplyOrder;
use datafusion_optimizer::{OptimizerConfig, OptimizerRule};

/// Mark on a subtree this rule rewrote, so a later pass does not pull again.
const MARK: &str = "__group_dim";

/// Fact must read at least this many times what the dimensions it pulls away from read.
const FACT_LARGER: u64 = 4;

#[derive(Debug, Default)]
pub struct GroupDim;

impl OptimizerRule for GroupDim {
    fn name(&self) -> &str {
        "group_dim"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(outer) = &plan else {
            return Ok(Transformed::no(plan));
        };
        match pull(outer, config) {
            Ok(Some(p)) => Ok(Transformed::yes(p)),
            Ok(None) | Err(_) => Ok(Transformed::no(plan)),
        }
    }
}

/// How one outer aggregate is taken apart.
#[derive(Clone)]
enum Piece {
    Sum(Expr),
    Count,
    Min(Expr),
    Max(Expr),
    Avg(Expr),
}

struct InnerField {
    name: String,
    piece: Piece,
}

fn pull(outer: &Aggregate, config: &dyn OptimizerConfig) -> Result<Option<LogicalPlan>> {
    if outer.group_expr.is_empty()
        || outer
            .group_expr
            .iter()
            .any(|e| matches!(e, Expr::GroupingSet(_)))
        || marked(&outer.input)
        || !once(&outer.input)
    {
        return Ok(None);
    }
    let pieces: Vec<InnerField> = outer
        .aggr_expr
        .iter()
        .map(|e| {
            let (core, _) = peel_coalesce(e);
            Ok(InnerField {
                name: alias_name(e),
                piece: piece(core)?,
            })
        })
        .collect::<Result<_>>()?;
    if pieces.is_empty() {
        return Ok(None);
    }
    let (stack, join_root) = peel(&outer.input)?;
    let Some((dim, fact, dim_key, fact_key)) =
        site(&join_root, &outer.group_expr, &outer.aggr_expr)
    else {
        return Ok(None);
    };
    let groups = names_in(&outer.group_expr);
    let aggrs = names_in(&outer.aggr_expr);
    let Some(dim) = attach_group_dims(dim, &join_root, &fact, &groups, &aggrs)? else {
        return Ok(None);
    };
    if selective_dimension(&dim) {
        return Ok(None);
    }
    match (bytes(&fact), bytes(&dim)) {
        (Some(f), Some(d)) if f < d.saturating_mul(FACT_LARGER) => return Ok(None),
        _ => {}
    }
    let (fact, dim, join_preds, on_top) = distribute_stack(&stack, fact, dim)?;
    if !scans_covered(&join_root, &fact, &dim) {
        return Ok(None);
    }
    let mut inner_aggr = Vec::new();
    let mut inner_names = Vec::new();
    for field in &pieces {
        match &field.piece {
            Piece::Sum(x) => {
                inner_names.push(field.name.clone());
                inner_aggr.push(checked_sum(x.clone()).alias(&field.name));
            }
            Piece::Count => {
                inner_names.push(field.name.clone());
                inner_aggr.push(count_lit().alias(&field.name));
            }
            Piece::Min(x) => {
                inner_names.push(field.name.clone());
                inner_aggr.push(min_agg(x.clone()).alias(&field.name));
            }
            Piece::Max(x) => {
                inner_names.push(field.name.clone());
                inner_aggr.push(max_agg(x.clone()).alias(&field.name));
            }
            Piece::Avg(x) => {
                let sum_name = format!("{}__sum", field.name);
                let count_name = format!("{}__count", field.name);
                inner_names.push(sum_name.clone());
                inner_names.push(count_name.clone());
                inner_aggr.push(checked_sum(x.clone()).alias(&sum_name));
                inner_aggr.push(count_expr(x.clone()).alias(&count_name));
            }
        }
    }
    let inner = Aggregate::try_new(
        Arc::new(fact),
        vec![Expr::Column(fact_key.clone())],
        inner_aggr,
    )?;
    let inner_marked = mark(Arc::new(LogicalPlan::Aggregate(inner)), config)?;
    let joined = LogicalPlan::Join(Join::try_new(
        Arc::new(dim),
        Arc::new(inner_marked),
        vec![(Expr::Column(dim_key), Expr::Column(fact_key))],
        None,
        JoinType::Inner,
        JoinConstraint::On,
        NullEquality::NullEqualsNothing,
        false,
    )?);
    let mut inner_plan = joined;
    for pred in join_preds {
        inner_plan = LogicalPlan::Filter(Filter::try_new(pred, Arc::new(inner_plan))?);
    }
    let inner_plan = rewrap(inner_plan, &on_top)?;
    if unsafe_join(&inner_plan) {
        return Ok(None);
    }
    let inner_cols: HashMap<String, Column> = inner_plan
        .schema()
        .columns()
        .into_iter()
        .map(|c| (c.name().to_string(), c))
        .collect();
    let mut outer_aggr = Vec::new();
    let mut avg_finish = Vec::new();
    let mut pos = 0usize;
    for field in &pieces {
        match &field.piece {
            Piece::Sum(_) | Piece::Count => {
                let n = &inner_names[pos];
                let c = match inner_cols.get(n) {
                    Some(c) => c,
                    None => return Ok(None),
                };
                outer_aggr.push(checked_sum(Expr::Column(c.clone())).alias(&field.name));
                pos += 1;
            }
            Piece::Min(_) => {
                let n = &inner_names[pos];
                let c = match inner_cols.get(n) {
                    Some(c) => c,
                    None => return Ok(None),
                };
                outer_aggr.push(min_agg(Expr::Column(c.clone())).alias(&field.name));
                pos += 1;
            }
            Piece::Max(_) => {
                let n = &inner_names[pos];
                let c = match inner_cols.get(n) {
                    Some(c) => c,
                    None => return Ok(None),
                };
                outer_aggr.push(max_agg(Expr::Column(c.clone())).alias(&field.name));
                pos += 1;
            }
            Piece::Avg(_) => {
                let sum_n = &inner_names[pos];
                let count_n = &inner_names[pos + 1];
                let (Some(sum_c), Some(count_c)) = (inner_cols.get(sum_n), inner_cols.get(count_n))
                else {
                    return Ok(None);
                };
                let sum_alias = format!("{sum_n}__outer");
                let count_alias = format!("{count_n}__outer");
                outer_aggr.push(checked_sum(Expr::Column(sum_c.clone())).alias(&sum_alias));
                outer_aggr.push(checked_sum(Expr::Column(count_c.clone())).alias(&count_alias));
                avg_finish.push((field.name.clone(), sum_alias, count_alias));
                pos += 2;
            }
        }
    }
    let agg = LogicalPlan::Aggregate(Aggregate::try_new(
        Arc::new(inner_plan),
        outer.group_expr.clone(),
        outer_aggr,
    )?);
    let plan = if avg_finish.is_empty() {
        agg
    } else {
        let drop: HashSet<_> = avg_finish
            .iter()
            .flat_map(|(_, s, c)| [s.as_str(), c.as_str()])
            .collect();
        let mut exprs = Vec::new();
        for col in agg.schema().columns() {
            if !drop.contains(col.name()) {
                exprs.push(Expr::Column(col));
            }
        }
        for (out, sum_a, count_a) in &avg_finish {
            let Some(sum_c) = agg
                .schema()
                .columns()
                .into_iter()
                .find(|c| c.name() == sum_a)
            else {
                return Ok(None);
            };
            let Some(count_c) = agg
                .schema()
                .columns()
                .into_iter()
                .find(|c| c.name() == count_a)
            else {
                return Ok(None);
            };
            let Some((_, out_field)) = outer.schema.iter().find(|(_, f)| f.name() == out) else {
                return Ok(None);
            };
            exprs.push(
                avg_expr(Expr::Column(sum_c), Expr::Column(count_c), out_field)?.alias(out.clone()),
            );
        }
        LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(agg))?)
    };
    let same = plan.schema().fields().len() == outer.schema.fields().len()
        && plan
            .schema()
            .iter()
            .zip(outer.schema.iter())
            .all(|((qa, a), (qb, b))| {
                qa == qb && a.name() == b.name() && a.data_type() == b.data_type()
            });
    Ok(same.then_some(plan))
}

fn avg_expr(sum: Expr, count: Expr, out_field: &arrow::datatypes::Field) -> Result<Expr> {
    use arrow::datatypes::DataType;
    use datafusion_common::ScalarValue;
    use datafusion_expr::expr::ScalarFunction;
    let scale = match out_field.data_type() {
        DataType::Decimal128(_, s) | DataType::Decimal256(_, s) => *s,
        DataType::Float64 => {
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                super::strict::Div::udf(),
                vec![
                    sum,
                    count,
                    Expr::Literal(ScalarValue::Int64(Some(0)), None),
                    Expr::Literal(ScalarValue::Utf8(Some("down".into())), None),
                ],
            )));
        }
        _ => 0,
    };
    Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
        super::strict::Div::udf(),
        vec![
            sum,
            count,
            Expr::Literal(ScalarValue::Int64(Some(scale as i64)), None),
            Expr::Literal(ScalarValue::Utf8(Some("down".into())), None),
        ],
    )))
}

fn peel(plan: &LogicalPlan) -> Result<(Vec<LogicalPlan>, LogicalPlan)> {
    let mut stack = Vec::new();
    let mut at = plan.clone();
    while matches!(at, LogicalPlan::Projection(_) | LogicalPlan::Filter(_)) {
        stack.push(at.clone());
        at = match &at {
            LogicalPlan::Projection(p) => p.input.as_ref().clone(),
            LogicalPlan::Filter(f) => f.input.as_ref().clone(),
            _ => unreachable!(),
        };
    }
    Ok((stack, join_spine(&at)?))
}

fn join_spine(plan: &LogicalPlan) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::Join(j)
            if j.join_type == JoinType::Inner
                && j.null_equality == NullEquality::NullEqualsNothing
                && !j.null_aware
                && j.filter.is_none() =>
        {
            Ok(plan.clone())
        }
        LogicalPlan::SubqueryAlias(s) => join_spine(s.input.as_ref()),
        LogicalPlan::Projection(p) if p.expr.iter().all(|e| matches!(e, Expr::Column(_))) => {
            join_spine(p.input.as_ref())
        }
        _ => Ok(plan.clone()),
    }
}

fn site(
    root: &LogicalPlan,
    group_expr: &[Expr],
    aggr_expr: &[Expr],
) -> Option<(LogicalPlan, LogicalPlan, Column, Column)> {
    let groups = names_in(group_expr);
    let aggrs = names_in(aggr_expr);
    find_site(root, &groups, &aggrs)
}

fn names_in(exprs: &[Expr]) -> HashSet<String> {
    exprs
        .iter()
        .flat_map(|e| e.column_refs())
        .map(|c| c.name().to_string())
        .collect()
}

fn find_site(
    plan: &LogicalPlan,
    groups: &HashSet<String>,
    aggrs: &HashSet<String>,
) -> Option<(LogicalPlan, LogicalPlan, Column, Column)> {
    if let Some(input) = passes(plan) {
        return find_site(input, groups, aggrs);
    }
    if let Some(site) = find_site_inner(plan, groups, aggrs) {
        return Some(site);
    }
    let LogicalPlan::Join(j) = plan else {
        return None;
    };
    find_site(j.left.as_ref(), groups, aggrs).or_else(|| find_site(j.right.as_ref(), groups, aggrs))
}

fn find_site_inner(
    plan: &LogicalPlan,
    groups: &HashSet<String>,
    aggrs: &HashSet<String>,
) -> Option<(LogicalPlan, LogicalPlan, Column, Column)> {
    let LogicalPlan::Join(j) = plan else {
        return None;
    };
    if j.join_type != JoinType::Inner
        || j.null_equality != NullEquality::NullEqualsNothing
        || j.null_aware
        || j.filter.is_some()
    {
        return None;
    }
    // `(dimension join orders) join lineitem` where aggregates read lineitem alone.
    if let LogicalPlan::Join(inner) = strip_join(j.left.as_ref())
        && inner.join_type == JoinType::Inner
        && inner.null_equality == NullEquality::NullEqualsNothing
        && !inner.null_aware
        && inner.filter.is_none()
        && let [(Expr::Column(dim_k), Expr::Column(ord_k))] = inner.on.as_slice()
        && dim_fact(dim_k, &inner.left, groups)
        && fact_only(&j.right, groups, aggrs)
        && !foreign_groups(&inner.right, groups, aggrs)
    {
        let fact = LogicalPlan::Join(
            Join::try_new(
                Arc::clone(&inner.right),
                Arc::clone(&j.right),
                j.on.clone(),
                None,
                JoinType::Inner,
                JoinConstraint::On,
                NullEquality::NullEqualsNothing,
                false,
            )
            .ok()?,
        );
        return Some((
            inner.left.as_ref().clone(),
            fact,
            dim_k.clone(),
            ord_k.clone(),
        ));
    }
    None
}

/// Whether `plan` holds a `GROUP BY` column that is not an aggregate argument.
fn foreign_groups(plan: &LogicalPlan, groups: &HashSet<String>, aggrs: &HashSet<String>) -> bool {
    plan.schema()
        .columns()
        .iter()
        .any(|c| groups.contains(c.name()) && !aggrs.contains(c.name()))
}

fn passes(plan: &LogicalPlan) -> Option<&LogicalPlan> {
    match plan {
        LogicalPlan::SubqueryAlias(s) => passes(s.input.as_ref()),
        LogicalPlan::Projection(p) if p.expr.iter().all(|e| matches!(e, Expr::Column(_))) => {
            Some(p.input.as_ref())
        }
        _ => None,
    }
}

fn strip_join(plan: &LogicalPlan) -> &LogicalPlan {
    let mut at = plan;
    while let Some(next) = passes(at) {
        at = next;
    }
    at
}

fn dim_fact(key: &Column, side: &LogicalPlan, groups: &HashSet<String>) -> bool {
    side.schema().has_column(key)
        && side
            .schema()
            .columns()
            .iter()
            .any(|c| groups.contains(c.name()))
        && has_text(side)
}

fn fact_only(side: &LogicalPlan, groups: &HashSet<String>, aggrs: &HashSet<String>) -> bool {
    let cols = side.schema().columns();
    cols.iter().any(|c| aggrs.contains(c.name()))
        && !cols
            .iter()
            .any(|c| groups.contains(c.name()) && !aggrs.contains(c.name()))
}

fn has_text(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply(|p| {
        if let LogicalPlan::TableScan(s) = p {
            found = s.source.schema().fields().iter().any(|f| {
                matches!(
                    f.data_type(),
                    arrow::datatypes::DataType::Utf8
                        | arrow::datatypes::DataType::LargeUtf8
                        | arrow::datatypes::DataType::Utf8View
                )
            });
        }
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found
}

fn selective_dimension(dim: &LogicalPlan) -> bool {
    let mut selective = false;
    let _ = dim.apply(|p| {
        if let LogicalPlan::Filter(f) = p
            && matches!(f.input.as_ref(), LogicalPlan::TableScan(t) if !t.filters.is_empty())
            && plain(&f.predicate)
            && !f.predicate.is_volatile()
        {
            selective = true;
        }
        Ok(if selective {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    selective
}

fn plain(e: &Expr) -> bool {
    use datafusion_expr::Operator::*;
    match e {
        Expr::Column(_) | Expr::Literal(..) => true,
        Expr::Alias(a) => plain(&a.expr),
        Expr::BinaryExpr(b) => {
            matches!(b.op, Eq | NotEq | Lt | LtEq | Gt | GtEq | And | Or)
                && plain(&b.left)
                && plain(&b.right)
        }
        Expr::Not(x) | Expr::IsNull(x) | Expr::IsNotNull(x) => plain(x),
        Expr::Cast(c) => plain(&c.expr),
        _ => false,
    }
}

fn piece(e: &Expr) -> Result<Piece> {
    match unaliased(e) {
        Expr::AggregateFunction(f) if plain_agg(f) => match f.func.name() {
            "checked_sum" => Ok(Piece::Sum(f.params.args[0].clone())),
            "count" => Ok(Piece::Count),
            "min" => Ok(Piece::Min(f.params.args[0].clone())),
            "max" => Ok(Piece::Max(f.params.args[0].clone())),
            "checked_avg" => Ok(Piece::Avg(f.params.args[0].clone())),
            other => plan_err!("group_dim: unsupported aggregate {other}"),
        },
        _ => plan_err!("group_dim: expected aggregate"),
    }
}

fn plain_agg(f: &AggregateFunction) -> bool {
    !f.params.distinct
        && f.params.filter.is_none()
        && f.params.order_by.is_empty()
        && f.params.null_treatment.is_none()
        && (f.func.name() != "count" || f.params.args.len() <= 1)
}

fn checked_sum(arg: Expr) -> Expr {
    let udaf = super::checked::CheckedAgg::udaf(super::checked::Mode::Sum, None);
    Expr::AggregateFunction(AggregateFunction {
        func: udaf,
        params: AggregateFunctionParams {
            args: vec![arg],
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        },
    })
}

fn count_expr(arg: Expr) -> Expr {
    Expr::AggregateFunction(AggregateFunction {
        func: count_udaf(),
        params: AggregateFunctionParams {
            args: vec![arg],
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        },
    })
}

fn count_lit() -> Expr {
    count_expr(Expr::Literal(
        datafusion_common::ScalarValue::Int64(Some(1)),
        None,
    ))
}

fn min_agg(arg: Expr) -> Expr {
    Expr::AggregateFunction(AggregateFunction {
        func: min_udaf(),
        params: AggregateFunctionParams {
            args: vec![arg],
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        },
    })
}

fn max_agg(arg: Expr) -> Expr {
    Expr::AggregateFunction(AggregateFunction {
        func: max_udaf(),
        params: AggregateFunctionParams {
            args: vec![arg],
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        },
    })
}

fn scan_tables(plan: &LogicalPlan) -> HashSet<String> {
    let mut out = HashSet::new();
    let _ = plan.apply(|p| {
        if let LogicalPlan::TableScan(s) = p {
            out.insert(s.table_name.table().to_string());
        }
        Ok(TreeNodeRecursion::Continue)
    });
    out
}

/// Every table in the join must stay on the fact or dimension side the rewrite builds.
fn scans_covered(join_root: &LogicalPlan, fact: &LogicalPlan, dim: &LogicalPlan) -> bool {
    let mut covered = scan_tables(fact);
    covered.extend(scan_tables(dim));
    scan_tables(join_root).is_subset(&covered)
}

fn unsafe_join(plan: &LogicalPlan) -> bool {
    plan.exists(|p| {
        Ok(matches!(
            p,
            LogicalPlan::Join(j)
                if j.on.is_empty()
                    || j.filter.is_some()
                    || !matches!(
                        j.join_type,
                        JoinType::Inner
                            | JoinType::LeftSemi
                            | JoinType::RightSemi
                            | JoinType::LeftAnti
                            | JoinType::RightAnti
                    )
        ))
    })
    .unwrap_or(true)
}

fn peel_coalesce(e: &Expr) -> (&Expr, Option<Expr>) {
    let e = unaliased(e);
    match e {
        Expr::ScalarFunction(f) if f.func.name() == "coalesce" && f.args.len() >= 2 => {
            (unaliased(&f.args[0]), Some(f.args[1].clone()))
        }
        _ => (e, None),
    }
}

fn expr_in_schema(e: &Expr, schema: &DFSchema) -> bool {
    let mut cols = HashSet::new();
    expr_to_columns(e, &mut cols).is_ok() && cols.iter().all(|c| schema.index_of_column(c).is_ok())
}

fn distribute_stack(
    stack: &[LogicalPlan],
    mut fact: LogicalPlan,
    mut dim: LogicalPlan,
) -> Result<(LogicalPlan, LogicalPlan, Vec<Expr>, Vec<LogicalPlan>)> {
    let mut on_top = Vec::new();
    let mut join_preds = Vec::new();
    for node in stack {
        match node {
            LogicalPlan::Filter(f) => {
                let mut on_fact = Vec::new();
                let mut on_dim = Vec::new();
                let mut on_join = Vec::new();
                for p in split_conjunction_owned(f.predicate.clone()) {
                    if expr_in_schema(&p, fact.schema()) {
                        on_fact.push(p);
                    } else if expr_in_schema(&p, dim.schema()) {
                        on_dim.push(p);
                    } else {
                        on_join.push(p);
                    }
                }
                if let Some(e) = conjunction(on_fact) {
                    fact = LogicalPlan::Filter(Filter::try_new(e, Arc::new(fact))?);
                }
                if let Some(e) = conjunction(on_dim) {
                    dim = LogicalPlan::Filter(Filter::try_new(e, Arc::new(dim))?);
                }
                join_preds.extend(on_join);
            }
            LogicalPlan::Projection(p) => {
                if p.expr.iter().all(|e| expr_in_schema(e, fact.schema())) {
                    fact = LogicalPlan::Projection(Projection::try_new(
                        p.expr.clone(),
                        Arc::new(fact),
                    )?);
                } else if p.expr.iter().all(|e| expr_in_schema(e, dim.schema())) {
                    dim = LogicalPlan::Projection(Projection::try_new(
                        p.expr.clone(),
                        Arc::new(dim),
                    )?);
                }
            }
            _ => on_top.push(node.clone()),
        }
    }
    Ok((fact, dim, join_preds, on_top))
}

fn attach_group_dims(
    mut dim: LogicalPlan,
    root: &LogicalPlan,
    fact: &LogicalPlan,
    groups: &HashSet<String>,
    aggrs: &HashSet<String>,
) -> Result<Option<LogicalPlan>> {
    let fact_names: HashSet<_> = fact
        .schema()
        .columns()
        .iter()
        .map(|c| c.name().to_string())
        .collect();
    loop {
        let missing = groups
            .iter()
            .filter(|g| !aggrs.contains(*g) && !fact_names.contains(*g))
            .filter(|g| !dim.schema().columns().iter().any(|c| c.name() == **g))
            .cloned()
            .collect::<Vec<_>>();
        if missing.is_empty() {
            return Ok(Some(dim));
        }
        let Some((side, dim_col, side_col)) = extension_join(root, &dim, &missing) else {
            return Ok(None);
        };
        dim = LogicalPlan::Join(Join::try_new(
            Arc::new(dim),
            Arc::new(side),
            vec![(Expr::Column(dim_col), Expr::Column(side_col))],
            None,
            JoinType::Inner,
            JoinConstraint::On,
            NullEquality::NullEqualsNothing,
            false,
        )?);
    }
}

fn extension_join(
    root: &LogicalPlan,
    dim: &LogicalPlan,
    want: &[String],
) -> Option<(LogicalPlan, Column, Column)> {
    if let Some(input) = passes(root) {
        return extension_join(input, dim, want);
    }
    let LogicalPlan::Join(j) = root else {
        return None;
    };
    if j.join_type == JoinType::Inner && !j.null_aware && j.filter.is_none() {
        for (l, r) in &j.on {
            let (Expr::Column(l), Expr::Column(r)) = (l, r) else {
                continue;
            };
            if let Some(site) = extension_side(&j.left, &j.right, dim, want, l, r) {
                return Some(site);
            }
            if let Some(site) = extension_side(&j.right, &j.left, dim, want, r, l) {
                return Some(site);
            }
        }
    }
    extension_join(j.left.as_ref(), dim, want)
        .or_else(|| extension_join(j.right.as_ref(), dim, want))
}

fn extension_side(
    probe: &LogicalPlan,
    other: &LogicalPlan,
    _dim: &LogicalPlan,
    want: &[String],
    dim_col: &Column,
    other_col: &Column,
) -> Option<(LogicalPlan, Column, Column)> {
    if !want
        .iter()
        .any(|w| other.schema().columns().iter().any(|c| c.name() == *w))
    {
        return None;
    }
    if !other.schema().has_column(other_col) || !probe.schema().has_column(dim_col) {
        return None;
    }
    Some((other.clone(), dim_col.clone(), other_col.clone()))
}

fn rewrap(mut plan: LogicalPlan, stack: &[LogicalPlan]) -> Result<LogicalPlan> {
    for node in stack.iter().rev() {
        plan = match node {
            LogicalPlan::Filter(f) => {
                LogicalPlan::Filter(Filter::try_new(f.predicate.clone(), Arc::new(plan))?)
            }
            LogicalPlan::Projection(p) => {
                LogicalPlan::Projection(Projection::try_new(p.expr.clone(), Arc::new(plan))?)
            }
            _ => plan,
        };
    }
    Ok(plan)
}

fn mark(plan: Arc<LogicalPlan>, config: &dyn OptimizerConfig) -> Result<LogicalPlan> {
    Ok(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
        plan,
        config.alias_generator().next(MARK),
    )?))
}

fn marked(plan: &LogicalPlan) -> bool {
    plan.exists(|p| {
        Ok(matches!(
            p,
            LogicalPlan::SubqueryAlias(s) if s.alias.table().starts_with(MARK)
        ))
    })
    .unwrap_or(true)
}

fn once(plan: &LogicalPlan) -> bool {
    let mut once = true;
    let _ = plan.apply_with_subqueries(|n| {
        once = !n.contains_outer_reference()
            && n.expressions().iter().all(|e| !e.is_volatile())
            && !matches!(n, LogicalPlan::RecursiveQuery(_));
        Ok(if once {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    });
    once
}

fn bytes(plan: &LogicalPlan) -> Option<u64> {
    super::joinedgroups::bytes(plan)
}

fn alias_name(e: &Expr) -> String {
    match e {
        Expr::Alias(a) => a.name.clone(),
        _ => e.schema_name().to_string(),
    }
}

fn unaliased(e: &Expr) -> &Expr {
    match e {
        Expr::Alias(a) => unaliased(&a.expr),
        _ => e,
    }
}
