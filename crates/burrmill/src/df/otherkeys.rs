//! `OtherKeys`: an `EXISTS` or `NOT EXISTS` of "a row of the same key with another value" joins the
//! key's smallest and largest value, not every row.
//!
//! TPC-H Q21 asks, of `lineitem` against itself, whether an order has a line from another
//! supplier: a semi join and an anti join on `l_orderkey` with `l2.l_suppkey <> l1.l_suppkey`
//! beside it. As hash joins they build on all 60M rows at SF10, which do not fit in 2 GiB, so the
//! sort-merge fallback ([`super::spillingjoins`]) sorted both builds and spilled 900 MB, 2,043 ms
//! against DuckDB's 640. A row of the key has another value exactly when the key's smallest or its
//! largest differs from this row's, so the build side can be the 15M keys with the two.
//!
//! The rows' values compare as the minimum and maximum order them, which a total order does: an
//! integer, date, timestamp or decimal column, of one type on both sides. A null on either side
//! leaves the comparison null in the filter as it does in the `<>`, and `min` and `max` skip the
//! nulls, so a key whose values are all null matches nothing, as before. Only a semi or anti join
//! on columns with nothing beside the `<>` in its filter; any other keeps its plan.
//!
//! For a small lookup table, group even without spill. A plain existence test needs only the
//! distinct keys. Otherwise a key repeated m and n times makes the hash join visit m*n pairs
//! before it discards the duplicates. For large inputs keep the streaming, spillable path below.

use std::sync::Arc;

use datafusion_common::ExprSchema;
use datafusion_common::{Column, JoinType, NullEquality, Result};
use datafusion_expr::logical_plan::{Aggregate, Join};
use datafusion_expr::{BinaryExpr, Expr, LogicalPlan, Operator};
use datafusion_functions_aggregate::min_max::{max, min};
use datafusion_optimizer::optimizer::ApplyOrder;
use datafusion_optimizer::{OptimizerConfig, OptimizerRule};

use datafusion_common::tree_node::Transformed;

const SMALLEST: &str = "__other_smallest";
const LARGEST: &str = "__other_largest";

#[derive(Debug)]
pub struct OtherKeys {
    pub(super) spill: bool,
    /// Bytes a build side's files may hold and keep their rows: half the statement pool.
    pub(super) build_bytes: u64,
}

impl OptimizerRule for OtherKeys {
    fn name(&self) -> &str {
        "other_keys"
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
        let LogicalPlan::Join(j) = &plan else {
            return Ok(Transformed::no(plan));
        };
        if !matches!(j.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
            || j.null_equality != NullEquality::NullEqualsNothing
            || j.null_aware
            || j.on.is_empty()
        {
            return Ok(Transformed::no(plan));
        }
        let [(_, Expr::Column(key))] = j.on.as_slice() else {
            return Ok(Transformed::no(plan));
        };
        let Some(table) = lookup_table(&j.right) else {
            return Ok(Transformed::no(plan));
        };
        let Some(bytes) = super::smallinputs::table_bytes(&table) else {
            return Ok(Transformed::no(plan));
        };
        // Leave room for decoding, the group states and the join itself. File size is an
        // estimate only. The statement pool still accounts for the aggregate as it grows.
        let small = bytes <= self.build_bytes / 32
            && j.right
                .schema()
                .field_from_column(key)?
                .data_type()
                .is_integer();
        let keys = vec![Expr::Column(key.clone())];
        if small && j.filter.is_none() {
            let groups = Aggregate::try_new(Arc::clone(&j.right), keys, vec![])?;
            return Ok(Transformed::yes(LogicalPlan::Join(Join {
                right: Arc::new(LogicalPlan::Aggregate(groups)),
                ..j.clone()
            })));
        }
        let Some((left, right)) = j.filter.as_ref().and_then(|f| other_value(f, j)) else {
            return Ok(Transformed::no(plan));
        };
        if !small
            && !(self.spill
                && bytes > self.build_bytes
                && table
                    .downcast_ref::<super::catalog::SegmentTable>()
                    .is_some_and(|t| super::runninggroups::all_sorted(t.located().1, &key.name)))
        {
            return Ok(Transformed::no(plan));
        }
        let groups = Aggregate::try_new(
            Arc::clone(&j.right),
            keys,
            vec![
                min(Expr::Column(right.clone())).alias(SMALLEST),
                max(Expr::Column(right)).alias(LARGEST),
            ],
        )?;
        let groups = Arc::new(LogicalPlan::Aggregate(groups));
        let schema = groups.schema();
        let at = schema.fields().len();
        let (smallest, largest) = (
            Column::from(schema.qualified_field(at - 2)),
            Column::from(schema.qualified_field(at - 1)),
        );
        let differs = |c: Column| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(Expr::Column(c)),
                Operator::NotEq,
                Box::new(Expr::Column(left.clone())),
            ))
        };
        let filter = differs(smallest).or(differs(largest));
        Ok(Transformed::yes(LogicalPlan::Join(Join {
            right: groups,
            filter: Some(filter),
            ..j.clone()
        })))
    }
}

/// The join filter's `<>`, as the left side's column and the right side's, when it is the whole
/// filter and both are of one orderable type.
fn other_value(f: &Expr, j: &Join) -> Option<(Column, Column)> {
    let Expr::BinaryExpr(b) = f else { return None };
    if b.op != Operator::NotEq {
        return None;
    }
    let (Expr::Column(x), Expr::Column(y)) = (b.left.as_ref(), b.right.as_ref()) else {
        return None;
    };
    let on_left = |c: &Column| j.left.schema().has_column(c);
    let on_right = |c: &Column| j.right.schema().has_column(c);
    let (l, r) = if on_left(x) && on_right(y) && !on_right(x) && !on_left(y) {
        (x, y)
    } else if on_left(y) && on_right(x) && !on_right(y) && !on_left(x) {
        (y, x)
    } else {
        return None;
    };
    let (lt, rt) = (
        j.left
            .schema()
            .field_from_column(l)
            .ok()?
            .data_type()
            .clone(),
        j.right
            .schema()
            .field_from_column(r)
            .ok()?
            .data_type()
            .clone(),
    );
    let orderable = lt.is_integer()
        || matches!(
            lt,
            arrow::datatypes::DataType::Date32
                | arrow::datatypes::DataType::Date64
                | arrow::datatypes::DataType::Timestamp(..)
                | arrow::datatypes::DataType::Decimal128(..)
        );
    (lt == rt && orderable).then(|| (l.clone(), r.clone()))
}

/// Only a single scan with row-preserving projections and filters. In particular, stop at
/// the aggregate we added on a previous optimizer pass.
fn lookup_table(mut plan: &LogicalPlan) -> Option<Arc<dyn datafusion_catalog::TableProvider>> {
    loop {
        match plan {
            LogicalPlan::Filter(f) => plan = &f.input,
            LogicalPlan::SubqueryAlias(a) => plan = &a.input,
            LogicalPlan::Projection(p)
                if p.expr.iter().all(|e| matches!(unalias(e), Expr::Column(_))) =>
            {
                plan = &p.input
            }
            LogicalPlan::TableScan(s) => {
                return datafusion_catalog::default_table_source::source_as_provider(&s.source)
                    .ok();
            }
            _ => return None,
        }
    }
}

fn unalias(e: &Expr) -> &Expr {
    match e {
        Expr::Alias(a) => unalias(&a.expr),
        _ => e,
    }
}

/// `KeysFirst`: where the rows that ask the question are guessed to fit in memory, the key set is
/// built from them first and the other rows are tested against it, not the other way round.
///
/// [`OtherKeys`] gives the join a build side of every key's smallest and largest value: 15M groups
/// and a pass of the group-by over all 60M `lineitem` rows at SF10, to answer 707.6K and 734.5K
/// lookups, about 5% of them (`docs/bench/reprofile-sf10-2026-12-11.md`). The side that asks is
/// already filtered, and a hash join may build on it. Built there, the join's table is one entry
/// per asking row, the other rows of the key stream past it, and the `<>` is tested on a match, so
/// no group is held for a key nobody asks about, and the join's filter on the other side's scan is
/// a lookup in that table.
///
/// Where the asking side is not estimated to fit in half the build limit ([`super::cardinality`],
/// statistics or a guess), the plan keeps its min/max groups, which hold a group at a time or spill.
/// An estimate too low is refused by the pool, as any hash join's build is.
#[derive(Debug)]
pub(super) struct KeysFirst {
    /// Bytes a build side may hold and stay a hash join: half the statement pool.
    pub(super) build_bytes: u64,
}

impl datafusion_session::PhysicalOptimizerRule for KeysFirst {
    fn optimize(
        &self,
        plan: Arc<dyn datafusion_physical_plan::ExecutionPlan>,
        _config: &datafusion_common::config::ConfigOptions,
    ) -> Result<Arc<dyn datafusion_physical_plan::ExecutionPlan>> {
        use datafusion_common::tree_node::TreeNode;
        plan.transform_up(|p| match self.rewrite_join(&p)? {
            Some(j) => Ok(Transformed::yes(j)),
            None => Ok(Transformed::no(p)),
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "keys_first"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The group-by under an [`OtherKeys`] join's build side: its one key, its value column, and the
/// rows it groups.
struct Groups {
    key: Arc<dyn datafusion_physical_expr::PhysicalExpr>,
    value: Arc<dyn datafusion_physical_expr::PhysicalExpr>,
    rows: Arc<dyn datafusion_physical_plan::ExecutionPlan>,
}

fn groups_of(p: &Arc<dyn datafusion_physical_plan::ExecutionPlan>) -> Option<Groups> {
    use datafusion_physical_plan::aggregates::{AggregateExec, AggregateMode};
    use datafusion_physical_plan::repartition::RepartitionExec;
    let fin = p.downcast_ref::<AggregateExec>()?;
    if !matches!(
        fin.mode(),
        AggregateMode::Final | AggregateMode::FinalPartitioned
    ) {
        return None;
    }
    let mut under = fin.input();
    if let Some(r) = under.downcast_ref::<RepartitionExec>() {
        under = r.input();
    }
    let partial = under.downcast_ref::<AggregateExec>()?;
    if *partial.mode() != AggregateMode::Partial
        || !partial.group_expr().is_single()
        || partial.group_expr().input_exprs().len() != 1
        || partial.filter_expr().iter().any(Option::is_some)
        || partial.limit_options().is_some()
    {
        return None;
    }
    let aggs = partial.aggr_expr();
    let [lo, hi] = aggs else { return None };
    if lo.name() != SMALLEST || hi.name() != LARGEST {
        return None;
    }
    let (lo_args, hi_args) = (lo.expressions(), hi.expressions());
    let ([a], [b]) = (lo_args.as_slice(), hi_args.as_slice()) else {
        return None;
    };
    if a.to_string() != b.to_string() {
        return None;
    }
    Some(Groups {
        key: Arc::clone(&partial.group_expr().input_exprs()[0]),
        value: Arc::clone(a),
        rows: Arc::clone(partial.input()),
    })
}

/// The estimate of the rows `p` gives at most, and the plan it was made on: a semi or anti join
/// gives rows of its left side, so it is no more than the left's.
fn at_most(
    p: &Arc<dyn datafusion_physical_plan::ExecutionPlan>,
) -> Option<(
    super::cardinality::Est,
    &Arc<dyn datafusion_physical_plan::ExecutionPlan>,
)> {
    use datafusion_physical_plan::joins::HashJoinExec;
    if let Some(j) = p.downcast_ref::<HashJoinExec>()
        && matches!(j.join_type(), JoinType::LeftSemi | JoinType::LeftAnti)
    {
        return at_most(j.left());
    }
    super::cardinality::estimate(p).map(|e| (e, p))
}

impl KeysFirst {
    fn rewrite_join(
        &self,
        p: &Arc<dyn datafusion_physical_plan::ExecutionPlan>,
    ) -> Result<Option<Arc<dyn datafusion_physical_plan::ExecutionPlan>>> {
        use datafusion_common::JoinSide;
        use datafusion_physical_expr::expressions::Column as PCol;
        use datafusion_physical_plan::joins::utils::{ColumnIndex, JoinFilter};
        use datafusion_physical_plan::joins::{HashJoinExec, PartitionMode};

        let Some(j) = p.downcast_ref::<HashJoinExec>() else {
            return Ok(None);
        };
        let semi = matches!(j.join_type(), JoinType::LeftSemi | JoinType::RightSemi);
        let anti = matches!(j.join_type(), JoinType::LeftAnti | JoinType::RightAnti);
        if !(semi || anti)
            || j.null_aware
            || j.null_equality() != NullEquality::NullEqualsNothing
            || j.on().len() != 1
            || j.filter().is_none()
        {
            return Ok(None);
        }
        // The side the join answers rows of, `asking`; the other holds the groups.
        let groups_left = matches!(j.join_type(), JoinType::RightSemi | JoinType::RightAnti);
        let (asking, grouped) = if groups_left {
            (j.right(), j.left())
        } else {
            (j.left(), j.right())
        };
        let Some(g) = groups_of(grouped) else {
            return Ok(None);
        };
        let fits = at_most(asking).is_some_and(|(e, at)| e.bytes(at) <= self.build_bytes / 2);
        if !fits {
            return Ok(None);
        }
        let Some(filter) = j.filter() else {
            return Ok(None);
        };
        let asking_side = if groups_left {
            JoinSide::Right
        } else {
            JoinSide::Left
        };
        let mut asked: Vec<usize> = filter
            .column_indices()
            .iter()
            .filter(|c| c.side == asking_side)
            .map(|c| c.index)
            .collect();
        asked.dedup();
        let [asked] = asked.as_slice() else {
            return Ok(None);
        };
        let (on_asking, _) = if groups_left {
            (&j.on()[0].1, &j.on()[0].0)
        } else {
            (&j.on()[0].0, &j.on()[0].1)
        };
        let (Some(value_idx), Some(_)) = (
            g.value.downcast_ref::<PCol>().map(|c| c.index()),
            g.key.downcast_ref::<PCol>(),
        ) else {
            return Ok(None);
        };
        let value_field = g.rows.schema().field(value_idx).clone();
        let asked_field = asking.schema().field(*asked).clone();
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            asked_field.clone(),
            value_field.clone(),
        ]));
        let expr: Arc<dyn datafusion_physical_expr::PhysicalExpr> =
            Arc::new(datafusion_physical_expr::expressions::BinaryExpr::new(
                Arc::new(PCol::new(asked_field.name(), 0)),
                Operator::NotEq,
                Arc::new(PCol::new(value_field.name(), 1)),
            ));
        let new_filter = JoinFilter::new(
            expr,
            vec![
                ColumnIndex {
                    index: *asked,
                    side: JoinSide::Left,
                },
                ColumnIndex {
                    index: value_idx,
                    side: JoinSide::Right,
                },
            ],
            schema,
        );
        let join_type = if semi {
            JoinType::LeftSemi
        } else {
            JoinType::LeftAnti
        };
        let built = j
            .builder()
            .with_new_children(vec![Arc::clone(asking), g.rows])?
            .with_type(join_type)
            .with_on(vec![(Arc::clone(on_asking), g.key)])
            .with_filter(Some(new_filter))
            .with_partition_mode(PartitionMode::CollectLeft)
            .build_exec()?;
        Ok(Some(built))
    }
}
