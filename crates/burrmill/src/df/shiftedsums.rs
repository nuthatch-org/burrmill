//! `ShiftedSums`: several `SUM(x + k)` over one integer `x` read one `SUM(x)` and one `COUNT(x)`.
//!
//! ClickBench Q30 is `SUM(ResolutionWidth)`, `SUM(ResolutionWidth + 1)`, up to `+ 89`: ninety
//! checked additions and ninety exact sums for every row. `SUM(x + k)` is `SUM(x) + k * COUNT(x)`,
//! which leaves one sum and one count per row and the rest per group. `COUNT(x)`, not `COUNT(*)`:
//! a row whose `x` is NULL adds no `k`, and over no rows the sum is NULL and stays so.
//!
//! Burrmill refuses `x + k` where it overflows, and a sum taken apart would not see that: beside a
//! SMALLINT the constant is a SMALLINT too, as in DuckDB, and 32,767 + 1 is refused. Some row
//! overflows exactly where the greatest `x` does, or the least for a negative `k`, so the same
//! checked addition runs on `MAX(x)` or `MIN(x)`, once for each group. Where the types show that no
//! `x` can overflow it is left out. The one difference is a group that a `HAVING` or a `LIMIT`
//! drops, which may now be dropped before its addition is checked.
//!
//! Both parts of the sum are exact: `checked_sum` accumulates wider than its output, and
//! `k * COUNT(x)` is a checked `DECIMAL(38, 0)`, which would take over 10^18 rows to leave.
//!
//! DataFusion has this rewrite for its own `sum` (`simplify_expr_op_literal`). It matches the `+`
//! operator, which `CheckedArithmetic` has replaced by then, and does not check for overflow.
//!
//! A lone `SUM(x + k)` is left alone, one addition a row being about what the count costs.

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, ScalarValue};
use datafusion_expr::expr::{AggregateFunction, ScalarFunction};
use datafusion_expr::logical_plan::{Aggregate, Projection};
use datafusion_expr::{
    AggregateUDF, Cast, Expr, ExprSchemable, LogicalPlan, Operator, ScalarUDF, lit, when,
};
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion_optimizer::analyzer::AnalyzerRule;

use super::checked::CheckedBinary;
use super::constants::constant;

#[derive(Debug)]
pub struct ShiftedSums {
    add: Arc<ScalarUDF>,
    mul: Arc<ScalarUDF>,
}

impl Default for ShiftedSums {
    fn default() -> Self {
        Self {
            add: CheckedBinary::udf(Some(Operator::Plus)),
            mul: CheckedBinary::udf(Some(Operator::Multiply)),
        }
    }
}

impl AnalyzerRule for ShiftedSums {
    fn name(&self) -> &str {
        "shifted_sums"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        super::dag::transform_up(plan, |p, _| {
            let LogicalPlan::Aggregate(a) = &p else {
                return Ok(Transformed::no(p));
            };
            Ok(match self.rewrite(a)? {
                Some(n) => Transformed::yes(n),
                None => Transformed::no(p),
            })
        })
        .map(|t| t.data)
    }
}

/// The sums of one `x` under one `FILTER`.
struct Base<'a> {
    x: &'a Expr,
    filter: &'a Option<Box<Expr>>,
    sum: &'a Arc<AggregateUDF>,
    /// Each sum's place among the aggregates, and what it sums.
    sums: Vec<(usize, Shifted<'a>)>,
}

/// `x + k`.
struct Shifted<'a> {
    x: &'a Expr,
    k: i128,
    /// The addition as written, where some `x` of its type overflows it.
    checked: Option<&'a Expr>,
}

/// What is computed once for each base.
#[derive(Clone, Copy, PartialEq)]
enum Part {
    Sum,
    Count,
    Min,
    Max,
}

impl Part {
    fn column(self, base: usize) -> String {
        let part = match self {
            Part::Sum => "sum",
            Part::Count => "count",
            Part::Min => "min",
            Part::Max => "max",
        };
        format!("__burrmill_shifted_{part}_{base}")
    }
}

impl Shifted<'_> {
    /// The `x` whose addition overflows if any does.
    fn extreme(&self) -> Option<Part> {
        self.checked.map(|_| match self.k < 0 {
            true => Part::Min,
            false => Part::Max,
        })
    }
}

impl Base<'_> {
    /// Whether two of its sums differ, so that one sum and a count replace at least two sums.
    fn shared(&self) -> bool {
        self.sums.iter().any(|(_, s)| s.k != self.sums[0].1.k)
    }

    /// The aggregates its sums are computed from, `b` being its place among the bases.
    fn parts(&self, b: usize, schema: &DFSchema) -> Result<Vec<Expr>> {
        let call = |f, arg, part: Part| {
            let filter = self.filter.clone();
            let call = AggregateFunction::new_udf(f, vec![arg], false, filter, vec![], None);
            Expr::AggregateFunction(call).alias(part.column(b))
        };
        // The type `checked_sum` takes an integer as; no coercion runs after this rule.
        let wide = match self.x.get_type(schema)?.is_unsigned_integer() {
            true => DataType::UInt64,
            false => DataType::Int64,
        };
        let x = Expr::Cast(Cast::new(Box::new(self.x.clone()), wide));
        let mut parts = vec![
            call(Arc::clone(self.sum), x, Part::Sum),
            call(count_udaf(), self.x.clone(), Part::Count),
        ];
        for (part, f) in [(Part::Min, min_udaf()), (Part::Max, max_udaf())] {
            if self.sums.iter().any(|(_, s)| s.extreme() == Some(part)) {
                parts.push(call(f, self.x.clone(), part));
            }
        }
        Ok(parts)
    }
}

impl ShiftedSums {
    fn rewrite(&self, a: &Aggregate) -> Result<Option<LogicalPlan>> {
        let schema = a.input.schema();
        let mut bases: Vec<Base> = Vec::new();
        for (i, e) in a.aggr_expr.iter().enumerate() {
            let Some((f, s)) = shifted_sum(e, schema) else {
                continue;
            };
            let filter = &f.params.filter;
            match bases.iter_mut().find(|b| b.x == s.x && b.filter == filter) {
                Some(b) => b.sums.push((i, s)),
                None => bases.push(Base {
                    x: s.x,
                    filter,
                    sum: &f.func,
                    sums: vec![(i, s)],
                }),
            }
        }
        bases.retain(Base::shared);
        if bases.is_empty() {
            return Ok(None);
        }

        // The aggregates that are computed from a base's, by their place.
        let mut rewritten: Vec<Option<Expr>> = vec![None; a.aggr_expr.len()];
        let mut parts = Vec::new();
        for (b, base) in bases.iter().enumerate() {
            parts.extend(base.parts(b, schema)?);
            for (i, s) in &base.sums {
                rewritten[*i] = Some(self.over_parts(b, s)?);
            }
        }
        let kept = a.aggr_expr.iter().zip(&rewritten);
        let kept = kept.filter(|(_, r)| r.is_none()).map(|(e, _)| e.clone());
        let aggregates = kept.chain(parts).collect();
        let parts = Aggregate::try_new(Arc::clone(&a.input), a.group_expr.clone(), aggregates)?;

        // The aggregate's own columns, in its order and under its names: its groups, then its
        // aggregates, of which the ones kept come first in `parts` too.
        let groups = a.schema.fields().len() - a.aggr_expr.len();
        let of_parts = Arc::clone(&parts.schema);
        let mut kept = of_parts.iter();
        let rewritten = std::iter::repeat_n(None, groups).chain(rewritten);
        let columns: Vec<Expr> = rewritten
            .enumerate()
            .filter_map(|(i, r)| match r {
                Some(e) => Some(e.alias(a.schema.field(i).name())),
                None => kept.next().map(|f| Expr::Column(Column::from(f))),
            })
            .collect();
        let out = Projection::try_new(columns, Arc::new(LogicalPlan::Aggregate(parts)))?;
        // What reads the aggregate was typed against it.
        let same = out.schema.fields().len() == a.schema.fields().len()
            && out.schema.iter().zip(a.schema.iter()).all(|(n, o)| {
                n.0 == o.0 && n.1.name() == o.1.name() && n.1.data_type() == o.1.data_type()
            });
        Ok(same.then_some(LogicalPlan::Projection(out)))
    }

    /// `SUM(x + k)` over the parts of base `b`: `SUM(x) + k * COUNT(x)`, and an error where the
    /// extreme `x` overflows. That `x` is NULL only where the sum is.
    fn over_parts(&self, b: usize, s: &Shifted) -> Result<Expr> {
        let column = |part: Part| Expr::Column(Column::new_unqualified(part.column(b)));
        if s.k == 0 {
            return Ok(column(Part::Sum));
        }
        let call = |f: &Arc<ScalarUDF>, l, r| {
            Expr::ScalarFunction(ScalarFunction::new_udf(Arc::clone(f), vec![l, r]))
        };
        // The type of an integer's sum.
        let count = Cast::new(Box::new(column(Part::Count)), DataType::Decimal128(38, 0));
        let k = lit(ScalarValue::Decimal128(Some(s.k), 38, 0));
        let sum = call(
            &self.add,
            column(Part::Sum),
            call(&self.mul, Expr::Cast(count), k),
        );
        let (Some(extreme), Some(checked)) = (s.extreme(), s.checked) else {
            return Ok(sum);
        };
        let checked = checked.clone().transform_down(|e| {
            Ok(match e == *s.x {
                true => Transformed::new(column(extreme), true, TreeNodeRecursion::Jump),
                false => Transformed::no(e),
            })
        })?;
        when(checked.data.is_not_null(), sum).end()
    }
}

/// `e` as a plain `checked_sum` of an integer `x + k`, or of an integer alone.
fn shifted_sum<'a>(e: &'a Expr, schema: &DFSchema) -> Option<(&'a AggregateFunction, Shifted<'a>)> {
    let mut e = e;
    while let Expr::Alias(a) = e {
        e = &a.expr;
    }
    let Expr::AggregateFunction(f) = e else {
        return None;
    };
    let p = &f.params;
    if f.func.name() != "checked_sum"
        || p.distinct
        || !p.order_by.is_empty()
        || p.null_treatment.is_some()
        || p.filter.as_ref().is_some_and(|x| x.is_volatile())
    {
        return None;
    }
    let [arg] = p.args.as_slice() else {
        return None;
    };
    let s = shifted(widened(arg, schema), schema)?;
    (!s.x.is_volatile()).then_some((f, s))
}

fn shifted<'a>(e: &'a Expr, schema: &DFSchema) -> Option<Shifted<'a>> {
    let (lo, hi) = bounds(&e.get_type(schema).ok()?)?;
    let written = match e {
        Expr::ScalarFunction(f) => match (f.func.name(), f.args.as_slice()) {
            ("checked_add", [x, k]) if constant(k).is_some() => Some((x, constant(k)?.0?)),
            ("checked_add", [k, x]) if constant(k).is_some() => Some((x, constant(k)?.0?)),
            ("checked_sub", [x, k]) if constant(k).is_some() => Some((x, -constant(k)?.0?)),
            _ => None,
        },
        _ => None,
    };
    let Some((x, k)) = written else {
        return Some(Shifted {
            x: e,
            k: 0,
            checked: None,
        });
    };
    let x = widened(x, schema);
    let (least, most) = bounds(&x.get_type(schema).ok()?)?;
    let fits = lo <= least + k && most + k <= hi;
    Some(Shifted {
        x,
        k,
        checked: (!fits).then_some(e),
    })
}

/// `e` without the casts around it that take an integer to a type holding all of its own.
fn widened<'a>(e: &'a Expr, schema: &DFSchema) -> &'a Expr {
    if let Expr::Cast(c) = e
        && let Ok(from) = c.expr.get_type(schema)
        && let (Some(from), Some(to)) = (bounds(&from), bounds(c.field.data_type()))
        && to.0 <= from.0
        && from.1 <= to.1
    {
        return widened(&c.expr, schema);
    }
    e
}

/// The least and the greatest value of an integer type.
fn bounds(t: &DataType) -> Option<(i128, i128)> {
    Some(match t {
        DataType::Int8 => (i8::MIN.into(), i8::MAX.into()),
        DataType::Int16 => (i16::MIN.into(), i16::MAX.into()),
        DataType::Int32 => (i32::MIN.into(), i32::MAX.into()),
        DataType::Int64 => (i64::MIN.into(), i64::MAX.into()),
        DataType::UInt8 => (0, u8::MAX.into()),
        DataType::UInt16 => (0, u16::MAX.into()),
        DataType::UInt32 => (0, u32::MAX.into()),
        DataType::UInt64 => (0, u64::MAX.into()),
        _ => return None,
    })
}
