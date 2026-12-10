//! A recursive term of another type than its seed's, cast to the seed's (#425).
//!
//! The work table has the seed's schema, and a round's rows go back into it. A checked sum is
//! DECIMAL(38,0) where the seed's `1` is BIGINT, and DataFusion refuses the query where DuckDB
//! widens it. Here the recursive term is cast to the seed's types instead: what fits answers as
//! it would, and a value that does not fit fails the cast, loudly, as any other overflow does.

use std::sync::Arc;

use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::Transformed;
use datafusion_common::{Column, Result};
use datafusion_expr::logical_plan::Projection;
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, RecursiveQuery};
use datafusion_optimizer::analyzer::AnalyzerRule;

#[derive(Debug, Default)]
pub struct RecursiveTypes;

impl AnalyzerRule for RecursiveTypes {
    fn name(&self) -> &str {
        "recursive_types"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        super::dag::transform_up(plan, |p, _| match p {
            LogicalPlan::RecursiveQuery(r) => cast_recursive_term(r),
            p => Ok(Transformed::no(p)),
        })
        .map(|t| t.data)
    }
}

fn cast_recursive_term(r: RecursiveQuery) -> Result<Transformed<LogicalPlan>> {
    let seed = Arc::clone(r.static_term.schema());
    let step = Arc::clone(r.recursive_term.schema());
    let same = seed.fields().len() == step.fields().len()
        && seed
            .fields()
            .iter()
            .zip(step.fields().iter())
            .all(|(a, b)| a.data_type() == b.data_type());
    // A different number of columns is DataFusion's to refuse.
    if same || seed.fields().len() != step.fields().len() {
        return Ok(Transformed::no(LogicalPlan::RecursiveQuery(r)));
    }
    let exprs = step
        .iter()
        .zip(seed.fields().iter())
        .map(|((q, f), want)| {
            let col = Expr::Column(Column::new(q.cloned(), f.name()));
            let col = match f.data_type() == want.data_type() {
                true => col,
                false => col.cast_to(want.data_type(), &step)?,
            };
            Ok(col.alias(want.name()))
        })
        .collect::<Result<Vec<_>>>()?;
    let recursive = Projection::try_new(exprs, Arc::clone(&r.recursive_term))?;
    Ok(Transformed::yes(LogicalPlan::RecursiveQuery(
        RecursiveQuery {
            recursive_term: Arc::new(LogicalPlan::Projection(recursive)),
            ..r
        },
    )))
}
