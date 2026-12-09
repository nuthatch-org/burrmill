//! Rows a plan is estimated to give, from the footers' row counts and ranges, for
//! [`super::buildside`] to choose a hash join's build side by.
//!
//! [`super::buildside::bytes_kept`] compares the bytes each side reads cut by a System R guess per
//! filter, which cannot tell TPC-H Q7's 15.00M orders (773 MB) from the 1.46M `lineitem` rows
//! that probe them. Here a scan is its footers' row count, a range predicate keeps the share of
//! the column's min/max it covers, an equality `1/ndv` where a dictionary said how many values the
//! column has, and an inner equi-join `|L|·|R| / max(ndv)`, as the join's keys' ranges bound the
//! ndv. The estimate says whether it is [`Est::stats`]: every factor came from statistics. Any
//! conjunct, operator or key it cannot read from them makes it a guess, and `None` where it
//! cannot say at all; the caller then keeps the rule it had.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion_common::JoinType;
use datafusion_common::ScalarValue;
use datafusion_common::stats::Precision;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, InListExpr, Literal, TryCastExpr,
};
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::joins::HashJoinExec;

/// What the footers say of one column.
#[derive(Clone, Debug, Default)]
struct Col {
    min: Option<f64>,
    max: Option<f64>,
    ndv: Option<f64>,
}

/// The rows a plan is estimated to give.
#[derive(Clone, Debug)]
pub(super) struct Est {
    pub rows: f64,
    /// Whether every factor of `rows` came from statistics and none from a guess.
    pub stats: bool,
    cols: HashMap<String, Col>,
}

impl Est {
    /// The bytes of those rows, from the width of the columns `p` gives.
    pub fn bytes(&self, p: &Arc<dyn ExecutionPlan>) -> u64 {
        let width: f64 = p
            .schema()
            .fields()
            .iter()
            .map(|f| f.data_type().primitive_width().map_or(24.0, |w| w as f64))
            .sum();
        (self.rows * width.max(1.0)) as u64
    }
}

/// The operators that give the rows of their one input, as far as a count is concerned.
const PASSES: [&str; 6] = [
    "ProjectionExec",
    "RepartitionExec",
    "CoalescePartitionsExec",
    "CoalesceBatchesExec",
    "CancelExec",
    "CompactViewsExec",
];

/// The rows `p` gives, or `None` where it holds an operator, or a scan without statistics, that
/// this does not read.
pub(super) fn estimate(p: &Arc<dyn ExecutionPlan>) -> Option<Est> {
    estimate_inner(p)
}

fn estimate_inner(p: &Arc<dyn ExecutionPlan>) -> Option<Est> {
    if let Some(definition) = super::sharing::definition(p) {
        return estimate(&definition);
    }
    if let Some(d) = p.downcast_ref::<DataSourceExec>() {
        d.data_source().downcast_ref::<FileScanConfig>()?;
        let stats = d.data_source().partition_statistics(None).ok()?;
        // A scan with a predicate of its own says its rows inexact; the filter above it, which
        // stays, is what cuts them here.
        let rows = *stats.num_rows.get_value()?;
        let cols = p
            .schema()
            .fields()
            .iter()
            .zip(&stats.column_statistics)
            .map(|(f, s)| {
                let ndv = match s.distinct_count {
                    Precision::Exact(n) | Precision::Inexact(n) => Some(n as f64),
                    Precision::Absent => None,
                };
                let col = Col {
                    min: s.min_value.get_value().and_then(as_f64),
                    max: s.max_value.get_value().and_then(as_f64),
                    ndv,
                };
                (f.name().clone(), col)
            })
            .collect();
        return Some(Est {
            rows: rows as f64,
            stats: true,
            cols,
        });
    }
    if let Some(f) = p.downcast_ref::<FilterExec>() {
        if super::buildside::having_of(f.input()) {
            return None;
        }
        let mut e = estimate(f.input())?;
        let (share, stats) = selectivity(f.predicate(), &e.cols, e.rows);
        e.rows = (e.rows * share).max(1.0).min(e.rows);
        e.stats &= stats;
        return Some(e);
    }
    if let Some(j) = p.downcast_ref::<HashJoinExec>() {
        if *j.join_type() != JoinType::Inner || j.filter().is_some() || j.null_aware {
            return None;
        }
        let (l, r) = (estimate(j.left())?, estimate(j.right())?);
        let mut divisor = 1.0f64;
        for (lk, rk) in j.on() {
            let (lk, rk) = (lk.downcast_ref::<Column>()?, rk.downcast_ref::<Column>()?);
            let (ln, rn) = (key_ndv(&l, lk.name())?, key_ndv(&r, rk.name())?);
            divisor = divisor.max(ln.max(rn));
        }
        let mut cols = l.cols;
        cols.extend(r.cols);
        return Some(Est {
            rows: (l.rows * r.rows / divisor).max(1.0),
            stats: l.stats && r.stats,
            cols,
        });
    }
    if PASSES.contains(&p.name()) {
        return match p.children().as_slice() {
            [c] => estimate(c),
            _ => None,
        };
    }
    None
}

/// Distinct values of a join key among `e`'s rows: the column's dictionary count, or for a number
/// its range, and never more than the rows.
fn key_ndv(e: &Est, name: &str) -> Option<f64> {
    let c = e.cols.get(name)?;
    let ndv = c
        .ndv
        .or_else(|| Some(c.max? - c.min? + 1.0))
        .filter(|n| *n >= 1.0)?;
    Some(ndv.min(e.rows))
}

/// The share of rows `predicate` keeps, and whether it is from statistics alone.
fn selectivity(
    predicate: &Arc<dyn PhysicalExpr>,
    cols: &HashMap<String, Col>,
    rows: f64,
) -> (f64, bool) {
    let mut conjuncts = Vec::new();
    super::buildside::split_and(predicate, &mut conjuncts);
    // Each column's range, from every bound on it.
    let mut ranges: Vec<(String, f64, f64)> = Vec::new();
    let mut guessed_ranges: Vec<&Column> = Vec::new();
    let (mut share, mut stats) = (1.0, true);
    for c in conjuncts {
        if let Some((col, lo, hi)) = bound(c) {
            if let Some(Col {
                min: Some(min),
                max: Some(max),
                ..
            }) = cols.get(col.name())
            {
                match ranges.iter_mut().find(|r| r.0 == col.name()) {
                    Some(r) => (r.1, r.2) = (r.1.max(lo), r.2.min(hi)),
                    None => ranges.push((col.name().to_string(), lo.max(*min), hi.min(*max))),
                }
                continue;
            }
            // No range to read it against: one guess for the column's bounds, as `kept` makes.
            stats = false;
            if guessed_ranges.contains(&col) {
                continue;
            }
            guessed_ranges.push(col);
            share *= super::buildside::kept_conjunct(c);
            continue;
        }
        let (s, known) = conjunct(c, cols, rows);
        share *= s;
        stats &= known;
    }
    for (name, lo, hi) in ranges {
        let c = &cols[&name];
        let (min, max) = (c.min.unwrap_or(0.0), c.max.unwrap_or(0.0));
        share *= if max > min {
            ((hi - lo).max(0.0) / (max - min)).clamp(0.0, 1.0)
        } else {
            1.0
        };
    }
    (share, stats)
}

/// The share one conjunct that is not a range bound keeps, and whether it is from statistics.
fn conjunct(e: &Arc<dyn PhysicalExpr>, cols: &HashMap<String, Col>, rows: f64) -> (f64, bool) {
    if let Some(b) = e.as_ref().downcast_ref::<BinaryExpr>() {
        match b.op() {
            Operator::Or => {
                let (l, ls) = selectivity(b.left(), cols, rows);
                let (r, rs) = selectivity(b.right(), cols, rows);
                return ((l + r).min(1.0), ls && rs);
            }
            Operator::Eq | Operator::NotEq => {
                let known = match (
                    column(b.left()),
                    literal(b.right()),
                    column(b.right()),
                    literal(b.left()),
                ) {
                    (Some(c), Some(_), _, _) | (_, _, Some(c), Some(_)) => {
                        cols.get(c.name()).and_then(|c| c.ndv)
                    }
                    _ => None,
                };
                if let Some(ndv) = known.filter(|n| *n >= 1.0) {
                    let eq = 1.0 / ndv;
                    return (
                        if *b.op() == Operator::Eq {
                            eq
                        } else {
                            1.0 - eq
                        },
                        true,
                    );
                }
            }
            _ => {}
        }
    }
    if let Some(i) = e.as_ref().downcast_ref::<InListExpr>() {
        if let Some(ndv) = column(i.expr())
            .and_then(|c| cols.get(c.name()))
            .and_then(|c| c.ndv)
            .filter(|n| *n >= 1.0 && i.list().iter().all(|l| literal(l).is_some()))
        {
            let any = (i.list().len() as f64 / ndv).min(1.0);
            return (if i.negated() { 1.0 - any } else { any }, true);
        }
    }
    (super::buildside::kept_conjunct(e), false)
}

/// A range comparison of a column with a constant as the interval of values it keeps.
fn bound(e: &Arc<dyn PhysicalExpr>) -> Option<(&Column, f64, f64)> {
    let b = e.as_ref().downcast_ref::<BinaryExpr>()?;
    let (col, lit, op) = match (
        column(b.left()),
        literal(b.right()),
        column(b.right()),
        literal(b.left()),
    ) {
        (Some(c), Some(l), _, _) => (c, l, *b.op()),
        (_, _, Some(c), Some(l)) => (c, l, b.op().swap()?),
        _ => return None,
    };
    let v = as_f64(lit)?;
    match op {
        Operator::Lt | Operator::LtEq => Some((col, f64::NEG_INFINITY, v)),
        Operator::Gt | Operator::GtEq => Some((col, v, f64::INFINITY)),
        _ => None,
    }
}

fn column(e: &Arc<dyn PhysicalExpr>) -> Option<&Column> {
    if let Some(c) = e.as_ref().downcast_ref::<CastExpr>() {
        return column(c.expr());
    }
    if let Some(c) = e.as_ref().downcast_ref::<TryCastExpr>() {
        return column(c.expr());
    }
    e.as_ref().downcast_ref::<Column>()
}

fn literal(e: &Arc<dyn PhysicalExpr>) -> Option<&ScalarValue> {
    if let Some(c) = e.as_ref().downcast_ref::<CastExpr>() {
        return literal(c.expr());
    }
    e.as_ref().downcast_ref::<Literal>().map(|l| l.value())
}

/// A number, decimal, date or timestamp as a number of the same scale wherever it comes from:
/// dates and timestamps in seconds.
fn as_f64(v: &ScalarValue) -> Option<f64> {
    use ScalarValue::*;
    Some(match v {
        Int8(Some(x)) => f64::from(*x),
        Int16(Some(x)) => f64::from(*x),
        Int32(Some(x)) => f64::from(*x),
        Int64(Some(x)) => *x as f64,
        UInt8(Some(x)) => f64::from(*x),
        UInt16(Some(x)) => f64::from(*x),
        UInt32(Some(x)) => f64::from(*x),
        UInt64(Some(x)) => *x as f64,
        Float32(Some(x)) => f64::from(*x),
        Float64(Some(x)) => *x,
        Decimal128(Some(x), _, s) => *x as f64 / 10f64.powi(i32::from(*s)),
        Date32(Some(x)) => f64::from(*x) * 86_400.0,
        Date64(Some(x)) => *x as f64 / 1e3,
        TimestampSecond(Some(x), _) => *x as f64,
        TimestampMillisecond(Some(x), _) => *x as f64 / 1e3,
        TimestampMicrosecond(Some(x), _) => *x as f64 / 1e6,
        TimestampNanosecond(Some(x), _) => *x as f64 / 1e9,
        _ => return None,
    })
}
