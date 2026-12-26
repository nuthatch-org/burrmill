//! `GroupDim`: an aggregate over a join tree computes partial aggregates on the fact side first,
//! then joins dimension tables, then finishes with a compensating aggregate.
//!
//! TPC-H Q10 groups by wide `customer` and `nation` strings after joining them to a quarter's
//! orders and the `lineitem` rows of `l_returnflag = 'R'`. The partial aggregate then holds every
//! string through the hash repartition and the join, though only `o_custkey` and the sum's columns
//! matter until the dimensions are met. Here the fact join is grouped by that key first, narrowed
//! to about 381K rows, and the dimensions are joined afterward.
//!
//! Only exact aggregates are taken apart (`checked_sum`, `checked_avg` through sum and count,
//! `count`, `min`, `max`), with the same wide partial state as today. A dimension whose own filter
//! is selective, guessed under a quarter of its rows, is left alone, as Q3's `customer` is.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, NullEquality, Result, plan_err};
use datafusion_expr::logical_plan::{Aggregate, Join, JoinConstraint, Projection, SubqueryAlias};
use datafusion_expr::{Expr, JoinType, LogicalPlan};
use datafusion_optimizer::optimizer::ApplyOrder;
use datafusion_optimizer::{OptimizerConfig, OptimizerRule};

/// Mark on a rebuilt join tree so later passes do not pull again.
const MARK: &str = "__group_dim";

/// Stable partial-aggregate join key, so projection pushdown cannot drop the fact boundary column.
pub(super) const KEY: &str = "__group_dim_key";

/// Fact must read at least this many times what the dimensions it pulls up read together.
const FACT_LARGER: u64 = 4;

/// A dimension filter guessed below this share is selective; the rewrite is refused.
const SELECTIVE: f64 = 0.25;

#[derive(Debug, Default)]
pub struct GroupDim;

impl OptimizerRule for GroupDim {
    fn name(&self) -> &str {
        "group_dim"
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
        config: &dyn OptimizerConfig,
    ) -> Result<datafusion_common::tree_node::Transformed<LogicalPlan>> {
        use datafusion_common::tree_node::Transformed;
        if std::env::var_os("BURRMILL_DISABLE_GROUP_DIM").is_some_and(|v| v == "1") {
            return Ok(Transformed::no(plan));
        }
        let LogicalPlan::Aggregate(outer) = &plan else {
            return Ok(Transformed::no(plan));
        };
        match pull(outer, config) {
            Ok(Some(p)) => Ok(Transformed::yes(p)),
            Ok(None) | Err(_) => Ok(Transformed::no(plan)),
        }
    }
}

struct JoinForest<'a> {
    leaves: Vec<&'a LogicalPlan>,
    edges: Vec<(usize, Column, usize, Column)>,
}

fn forest<'a>(plan: &'a LogicalPlan) -> Option<JoinForest<'a>> {
    if marked(plan) {
        return None;
    }
    let mut leaves = Vec::new();
    let mut edges = Vec::new();
    gather(plan, &mut leaves, &mut edges);
    (!leaves.is_empty()).then_some(JoinForest { leaves, edges })
}

fn gather<'a>(
    plan: &'a LogicalPlan,
    leaves: &mut Vec<&'a LogicalPlan>,
    edges: &mut JoinForestEdges,
) {
    if let Some(input) = passes(plan) {
        return gather(input, leaves, edges);
    }
    let LogicalPlan::Join(j) = plan else {
        leaves.push(plan);
        return;
    };
    if !plain_inner(j) {
        leaves.push(plan);
        return;
    }
    gather(&j.left, leaves, edges);
    gather(&j.right, leaves, edges);
    for (l, r) in &j.on {
        let (Expr::Column(l), Expr::Column(r)) = (l, r) else {
            continue;
        };
        if let (Some(li), Some(ri)) = (leaf_idx(leaves, l), leaf_idx(leaves, r))
            && li != ri
        {
            edges.push((li, l.clone(), ri, r.clone()));
        }
    }
}

type JoinForestEdges = Vec<(usize, Column, usize, Column)>;

fn leaf_idx(leaves: &[&LogicalPlan], c: &Column) -> Option<usize> {
    leaves.iter().position(|l| l.schema().has_column(c))
}

fn classify(
    forest: &JoinForest<'_>,
    outer: &Aggregate,
) -> Option<(HashSet<usize>, HashSet<usize>, Column)> {
    if outer
        .group_expr
        .iter()
        .any(|e| matches!(e, Expr::GroupingSet(_)))
    {
        return None;
    }
    let aggr_cols: HashSet<Column> = outer
        .aggr_expr
        .iter()
        .flat_map(|e| e.column_refs())
        .cloned()
        .collect();
    let group_cols: HashSet<Column> = outer
        .group_expr
        .iter()
        .flat_map(|e| e.column_refs())
        .cloned()
        .collect();
    let mut dims = HashSet::new();
    let mut seeds = HashSet::new();
    for (i, leaf) in forest.leaves.iter().enumerate() {
        let cols: HashSet<Column> = leaf.schema().columns().into_iter().collect();
        let aggr_here = cols.iter().any(|c| aggr_cols.contains(c));
        let group_here = cols.iter().any(|c| group_cols.contains(c));
        let text_group = group_here
            && cols
                .iter()
                .any(|c| group_cols.contains(c) && text_col(leaf, c));
        if text_group || (group_here && !aggr_here) {
            dims.insert(i);
        }
        if aggr_here {
            seeds.insert(i);
        }
    }
    let facts = fact_component(forest, &seeds, &dims);
    if facts.is_empty() || dims.is_empty() {
        return None;
    }
    // TPC-H Q10-shaped plans group wide columns from at least two dimension tables; Q5 and Q18
    // group a single dimension or none, and pulling there broke transitive key plans (#433).
    let text_dim_groups = dims
        .iter()
        .filter(|&&d| {
            forest.leaves[d]
                .schema()
                .columns()
                .iter()
                .any(|c| group_cols.contains(c) && text_col(forest.leaves[d], c))
        })
        .count();
    if text_dim_groups < 2 {
        return None;
    }
    for &(lf, ref lc, ld, ref rc) in &forest.edges {
        if facts.contains(&lf) && dims.contains(&ld) {
            return Some((facts, dims, lc.clone()));
        }
        if facts.contains(&ld) && dims.contains(&lf) {
            return Some((facts, dims, rc.clone()));
        }
    }
    None
}

/// Every leaf reachable from a row the aggregates read, without crossing a dimension leaf.
fn fact_component(
    forest: &JoinForest<'_>,
    seeds: &HashSet<usize>,
    dims: &HashSet<usize>,
) -> HashSet<usize> {
    let mut facts = HashSet::new();
    let mut stack: Vec<usize> = seeds.iter().copied().collect();
    while let Some(i) = stack.pop() {
        if dims.contains(&i) || !facts.insert(i) {
            continue;
        }
        for &(lf, _, ld, _) in &forest.edges {
            if lf == i && !dims.contains(&ld) {
                stack.push(ld);
            }
            if ld == i && !dims.contains(&lf) {
                stack.push(lf);
            }
        }
    }
    facts
}

fn text_col(leaf: &LogicalPlan, c: &Column) -> bool {
    leaf.schema()
        .qualified_field_from_column(c)
        .ok()
        .is_some_and(|(_, f)| {
            matches!(
                f.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
        })
}

fn pull(outer: &Aggregate, config: &dyn OptimizerConfig) -> Result<Option<LogicalPlan>> {
    if marked(&outer.input) || !once(&outer.input) {
        return Ok(None);
    }
    let forest = match forest(&outer.input) {
        Some(f) => f,
        None => return Ok(None),
    };
    let (facts, dims, fact_key) = match classify(&forest, outer) {
        Some(x) => x,
        None => return Ok(None),
    };
    if !cost_ok(&forest, &facts, &dims) {
        return Ok(None);
    }
    if !outer.aggr_expr.iter().all(exact_aggr) {
        return Ok(None);
    }
    let fact_cols: HashSet<Column> = facts
        .iter()
        .flat_map(|&i| forest.leaves[i].schema().columns())
        .collect();
    if outer.group_expr.iter().any(|e| {
        e.column_refs()
            .into_iter()
            .any(|c| fact_cols.contains(c) && c != &fact_key)
    }) {
        return Ok(None);
    }
    for e in &outer.aggr_expr {
        if !e.column_refs().into_iter().all(|c| fact_cols.contains(c)) {
            return Ok(None);
        }
    }
    let fact_plan = match fact_subplan(&outer.input, &forest.leaves, &facts) {
        Some(p) => p,
        None => return Ok(None),
    };
    let (partial_aggr, partial_map) = partial_aggrs(outer)?;
    let partial = LogicalPlan::Aggregate(Aggregate::try_new(
        Arc::new(fact_plan),
        vec![Expr::Column(fact_key.clone())],
        partial_aggr,
    )?);
    let partial = pin_partial_key(partial)?;
    let mut plan = mark(partial, config)?;
    plan = attach_dims(&forest, &facts, &dims, &fact_key, plan)?;
    let rewritten = finalize_outer(outer, plan, &partial_map)?;
    if rewritten.schema().fields().len() != outer.schema.fields().len()
        || !rewritten
            .schema()
            .iter()
            .zip(outer.schema.iter())
            .all(|((qa, a), (qb, b))| {
                qa == qb && a.name() == b.name() && a.data_type() == b.data_type()
            })
    {
        return Ok(None);
    }
    Ok(Some(rewritten))
}

/// After partial aggregation by the fact key, each surviving row maps to one output group, so a
/// wide-key final hash aggregate only re-hashes strings. Project partial outputs instead; averages
/// still need a compensating aggregate today.
fn finalize_outer(
    outer: &Aggregate,
    input: LogicalPlan,
    partial_map: &HashMap<usize, PartialCol>,
) -> Result<LogicalPlan> {
    if partial_map
        .values()
        .any(|p| matches!(p.kind, PartialKind::Avg))
    {
        let final_aggr = final_aggrs(outer, partial_map)?;
        return Ok(LogicalPlan::Aggregate(Aggregate::try_new(
            Arc::new(input),
            outer.group_expr.clone(),
            final_aggr,
        )?));
    }
    let mut exprs = outer.group_expr.clone();
    for (i, _) in outer.aggr_expr.iter().enumerate() {
        let name = outer
            .schema
            .field(outer.group_expr.len() + i)
            .name()
            .clone();
        let col = &partial_map[&i].out;
        exprs.push(Expr::Column(col.clone()).alias(name));
    }
    Ok(LogicalPlan::Projection(Projection::try_new(
        exprs,
        Arc::new(input),
    )?))
}

/// Keep the fact boundary column and partial aggregate outputs under fixed names.
fn pin_partial_key(partial: LogicalPlan) -> Result<LogicalPlan> {
    let schema = partial.schema().clone();
    let mut exprs = vec![Expr::Column(Column::from(schema.qualified_field(0))).alias(KEY)];
    for i in 1..schema.fields().len() {
        exprs.push(Expr::Column(Column::from(schema.qualified_field(i))));
    }
    Ok(LogicalPlan::Projection(Projection::try_new(
        exprs,
        Arc::new(partial),
    )?))
}

struct PartialCol {
    out: Column,
    kind: PartialKind,
}

#[derive(Clone, Copy)]
enum PartialKind {
    Sum,
    Count,
    Min,
    Max,
    Avg,
}

fn partial_aggrs(outer: &Aggregate) -> Result<(Vec<Expr>, HashMap<usize, PartialCol>)> {
    let mut exprs = Vec::new();
    let mut map = HashMap::new();
    for (i, e) in outer.aggr_expr.iter().enumerate() {
        let name = outer
            .schema
            .field(outer.group_expr.len() + i)
            .name()
            .clone();
        match aggr_kind(e) {
            Some(PartialKind::Sum) | Some(PartialKind::Min) | Some(PartialKind::Max) => {
                let kind = aggr_kind(e).unwrap();
                exprs.push(unalias(e).clone().alias(name.clone()));
                map.insert(
                    i,
                    PartialCol {
                        out: Column::new(None::<String>, name),
                        kind,
                    },
                );
            }
            Some(PartialKind::Count) => {
                exprs.push(unalias(e).clone().alias(name.clone()));
                map.insert(
                    i,
                    PartialCol {
                        out: Column::new(None::<String>, name),
                        kind: PartialKind::Count,
                    },
                );
            }
            Some(PartialKind::Avg) => {
                exprs.push(unalias(e).clone().alias(name.clone()));
                map.insert(
                    i,
                    PartialCol {
                        out: Column::new(None::<String>, name),
                        kind: PartialKind::Avg,
                    },
                );
            }
            None => return plan_err!("unsupported aggregate in group_dim"),
        }
    }
    Ok((exprs, map))
}

fn final_aggrs(outer: &Aggregate, partial_map: &HashMap<usize, PartialCol>) -> Result<Vec<Expr>> {
    let mut out = Vec::with_capacity(outer.aggr_expr.len());
    for (i, e) in outer.aggr_expr.iter().enumerate() {
        let name = outer
            .schema
            .field(outer.group_expr.len() + i)
            .name()
            .clone();
        let pc = &partial_map[&i];
        let aggr = match pc.kind {
            PartialKind::Sum => fold_sum(&pc.out, name),
            PartialKind::Count => fold_count(&pc.out, name),
            PartialKind::Min => fold_min(&pc.out, name),
            PartialKind::Max => fold_max(&pc.out, name),
            PartialKind::Avg => fold_avg(&pc.out, e, name),
        };
        out.push(aggr);
    }
    Ok(out)
}

fn fold_sum(c: &Column, name: String) -> Expr {
    checked_sum(Expr::Column(c.clone())).alias(name)
}

fn fold_count(c: &Column, name: String) -> Expr {
    use datafusion_expr::expr::AggregateFunction;
    Expr::AggregateFunction(AggregateFunction::new_udf(
        datafusion_functions_aggregate::sum::sum_udaf(),
        vec![Expr::Column(c.clone())],
        false,
        None,
        vec![],
        None,
    ))
    .alias(name)
}

fn fold_min(c: &Column, name: String) -> Expr {
    use datafusion_expr::expr::AggregateFunction;
    Expr::AggregateFunction(AggregateFunction::new_udf(
        datafusion_functions_aggregate::min_max::min_udaf(),
        vec![Expr::Column(c.clone())],
        false,
        None,
        vec![],
        None,
    ))
    .alias(name)
}

fn fold_max(c: &Column, name: String) -> Expr {
    use datafusion_expr::expr::AggregateFunction;
    Expr::AggregateFunction(AggregateFunction::new_udf(
        datafusion_functions_aggregate::min_max::max_udaf(),
        vec![Expr::Column(c.clone())],
        false,
        None,
        vec![],
        None,
    ))
    .alias(name)
}

fn fold_avg(col: &Column, outer: &Expr, name: String) -> Expr {
    use datafusion_expr::expr::AggregateFunction;
    let Expr::AggregateFunction(f) = unalias(outer) else {
        return checked_sum(Expr::Column(col.clone())).alias(name);
    };
    Expr::AggregateFunction(AggregateFunction::new_udf(
        Arc::clone(&f.func),
        vec![Expr::Column(col.clone())],
        false,
        None,
        vec![],
        None,
    ))
    .alias(name)
}

fn checked_sum(arg: Expr) -> Expr {
    use datafusion_expr::expr::AggregateFunction;
    Expr::AggregateFunction(AggregateFunction::new_udf(
        super::checked::CheckedAgg::udaf(super::checked::Mode::Sum, None),
        vec![arg],
        false,
        None,
        vec![],
        None,
    ))
}

fn leaf_of_plan<'a>(leaves: &[&'a LogicalPlan], plan: &'a LogicalPlan) -> Option<usize> {
    leaves.iter().position(|&l| std::ptr::eq(l, plan))
}

fn fact_subplan(
    plan: &LogicalPlan,
    leaves: &[&LogicalPlan],
    facts: &HashSet<usize>,
) -> Option<LogicalPlan> {
    if let Some(input) = passes(plan) {
        return fact_subplan(input, leaves, facts);
    }
    let LogicalPlan::Join(j) = plan else {
        let i = leaf_of_plan(leaves, plan)?;
        return facts.contains(&i).then(|| plan.clone());
    };
    if !plain_inner(j) {
        let i = leaf_of_plan(leaves, plan)?;
        return facts.contains(&i).then(|| plan.clone());
    }
    let l = fact_subplan(&j.left, leaves, facts);
    let r = fact_subplan(&j.right, leaves, facts);
    match (l, r) {
        (Some(l), Some(r)) => Join::try_new(
            Arc::new(l),
            Arc::new(r),
            j.on.clone(),
            j.filter.clone(),
            JoinType::Inner,
            j.join_constraint,
            NullEquality::NullEqualsNothing,
            false,
        )
        .ok()
        .map(LogicalPlan::Join),
        (Some(one), None) | (None, Some(one)) => Some(one),
        (None, None) => None,
    }
}

fn attach_dims(
    forest: &JoinForest<'_>,
    facts: &HashSet<usize>,
    dims: &HashSet<usize>,
    fact_key: &Column,
    mut acc: LogicalPlan,
) -> Result<LogicalPlan> {
    let mut attached = HashSet::<usize>::new();
    let mut progress = true;
    while progress {
        progress = false;
        for &(li, ref lc, ri, ref rc) in &forest.edges {
            for (dim_i, fact_col, dim_col) in [(li, rc, lc), (ri, lc, rc)] {
                if !dims.contains(&dim_i) || attached.contains(&dim_i) {
                    continue;
                }
                let other = if dim_i == li { ri } else { li };
                let other_is_fact = facts.contains(&other) || attached.contains(&other);
                if !other_is_fact {
                    continue;
                }
                let acc_col = acc_join_col(fact_col, fact_key, &attached);
                let dim_plan = forest.leaves[dim_i].clone();
                acc = LogicalPlan::Join(Join::try_new(
                    Arc::new(dim_plan),
                    Arc::new(acc),
                    vec![(Expr::Column(dim_col.clone()), Expr::Column(acc_col))],
                    None,
                    JoinType::Inner,
                    JoinConstraint::On,
                    NullEquality::NullEqualsNothing,
                    false,
                )?);
                attached.insert(dim_i);
                progress = true;
            }
        }
    }
    if attached.len() != dims.len() {
        return plan_err!("could not attach every dimension");
    }
    Ok(acc)
}

fn acc_join_col(fact_col: &Column, fact_key: &Column, attached: &HashSet<usize>) -> Column {
    if attached.is_empty() || columns_join_same(fact_col, fact_key) {
        Column::new(None::<String>, KEY)
    } else {
        Column::new(None::<String>, fact_col.name())
    }
}

fn columns_join_same(a: &Column, b: &Column) -> bool {
    a.name() == b.name()
        && a.relation.as_ref().map(|r| r.table().to_string())
            == b.relation.as_ref().map(|r| r.table().to_string())
}

fn cost_ok(forest: &JoinForest<'_>, facts: &HashSet<usize>, dims: &HashSet<usize>) -> bool {
    if !dims.iter().any(|&d| dimension_has_text(forest.leaves[d])) {
        return false;
    }
    if dims.iter().any(|&d| selective(forest.leaves[d])) {
        return false;
    }
    let mut fact_bytes = 0u64;
    let mut dim_bytes = 0u64;
    let mut fact_measured = true;
    let mut dim_measured = true;
    for &i in facts {
        match super::joinedgroups::bytes(forest.leaves[i]) {
            Some(b) => fact_bytes = fact_bytes.saturating_add(b),
            None => fact_measured = false,
        }
    }
    for &i in dims {
        match super::joinedgroups::bytes(forest.leaves[i]) {
            Some(b) => dim_bytes = dim_bytes.saturating_add(b),
            None => dim_measured = false,
        }
    }
    if fact_measured && dim_measured {
        return dim_bytes > 0 && fact_bytes >= dim_bytes.saturating_mul(FACT_LARGER);
    }
    // Catalogue sizes missing: still allow when several facts feed one wide dimension tree.
    facts.len() >= 2 && dims.iter().any(|&d| dimension_has_text(forest.leaves[d]))
}

fn dimension_has_text(leaf: &LogicalPlan) -> bool {
    leaf.schema().fields().iter().any(|f| {
        matches!(
            f.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    })
}

fn selective(leaf: &LogicalPlan) -> bool {
    let mut share = 1.0f64;
    let _ = leaf.apply(|p| {
        match p {
            LogicalPlan::Filter(f) => share *= logical_kept(&f.predicate),
            LogicalPlan::TableScan(s) => {
                for e in &s.filters {
                    share *= logical_kept(e);
                }
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    });
    share < SELECTIVE
}

fn logical_kept(e: &Expr) -> f64 {
    use datafusion_expr::{BinaryExpr, Operator};
    match e {
        Expr::BinaryExpr(BinaryExpr {
            op: Operator::And,
            left,
            right,
        }) => logical_kept(left) * logical_kept(right),
        Expr::BinaryExpr(BinaryExpr {
            op: Operator::Eq,
            left,
            right,
        }) if matches!(left.as_ref(), Expr::Column(_))
            && matches!(right.as_ref(), Expr::Literal(..)) =>
        {
            0.1
        }
        Expr::BinaryExpr(BinaryExpr {
            op: Operator::Eq,
            left,
            right,
        }) if matches!(right.as_ref(), Expr::Column(_))
            && matches!(left.as_ref(), Expr::Literal(..)) =>
        {
            0.1
        }
        Expr::Between(_) => 0.33,
        _ => 1.0,
    }
}

fn exact_aggr(e: &Expr) -> bool {
    aggr_kind(e).is_some()
}

fn aggr_kind(e: &Expr) -> Option<PartialKind> {
    let Expr::AggregateFunction(a) = unalias(e) else {
        return None;
    };
    if a.params.distinct || a.params.filter.is_some() || !a.params.order_by.is_empty() {
        return None;
    }
    match a.func.name() {
        "checked_sum" if a.params.args.len() == 1 => Some(PartialKind::Sum),
        "checked_avg" if a.params.args.len() == 1 => Some(PartialKind::Avg),
        "count" => Some(PartialKind::Count),
        "min" => Some(PartialKind::Min),
        "max" => Some(PartialKind::Max),
        _ => None,
    }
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

fn mark(plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<LogicalPlan> {
    Ok(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
        Arc::new(plan),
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

fn plain_inner(j: &Join) -> bool {
    j.join_type == JoinType::Inner
        && j.filter.is_none()
        && j.null_equality == NullEquality::NullEqualsNothing
        && !j.null_aware
}

fn passes(plan: &LogicalPlan) -> Option<&LogicalPlan> {
    match plan {
        LogicalPlan::Projection(p) if p.expr.iter().all(|e| matches!(e, Expr::Column(_))) => {
            Some(&p.input)
        }
        _ => None,
    }
}

fn unalias(e: &Expr) -> &Expr {
    match e {
        Expr::Alias(a) => unalias(&a.expr),
        _ => e,
    }
}
