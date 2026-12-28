//! Running aggregates over a frame from the partition's start to the current row, as one pass
//! over the partition: `max`, `min`, `sum`, `avg` and `count`.
//!
//! DataFusion's window operators evaluate a growing frame row by row, building a scalar for every
//! row: a running max over 224k rows cost 56 ms where DuckDB took 33, and the allocations ledger
//! carries the newest key forward this way three times per statement (#99). A running `sum` over
//! one million rows spent 1.1 s in `BoundedWindowAggExec` against 45 ms in the sort (#433).
//!
//! `sum`, `avg` and `count` are exact as `checked_sum`/`checked_avg` are (sum widens to `HUGEINT`
//! and refuses past 38 digits), and a RANGE frame gives every peer group the total through its
//! last row, as DuckDB does.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, Decimal128Array, Float64Array, Int64Array,
    PrimitiveArray,
};
use arrow::datatypes::{
    DataType, Decimal128Type, DecimalType, Field, FieldRef, Int32Type, Int64Type, UInt32Type,
    UInt64Type,
};
use arrow::row::{RowConverter, SortField};
use burrmill_arith::Limbs;
use datafusion_common::tree_node::Transformed;
use datafusion_common::{DFSchema, DataFusionError, Result, exec_err};
use datafusion_expr::expr::{WindowFunction, WindowFunctionDefinition};
use datafusion_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion_expr::{
    Expr, ExprSchemable, PartitionEvaluator, Signature, Volatility, WindowFrameBound,
    WindowFrameUnits, WindowUDF, WindowUDFImpl,
};

use super::wide::Wide;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Max,
    Min,
    Sum,
    Avg,
    Count,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Running {
    kind: Kind,
    /// `ROWS` frame (`true`), or `RANGE` with `keys` order-by arguments appended to the value.
    rows: bool,
    keys: usize,
    sig: Signature,
}

impl Running {
    fn udwf(kind: Kind, rows: bool, keys: usize) -> Arc<WindowUDF> {
        let sig = match kind {
            Kind::Max | Kind::Min => Signature::any(1, Volatility::Immutable),
            Kind::Sum | Kind::Avg | Kind::Count => Signature::user_defined(Volatility::Immutable),
        };
        Arc::new(WindowUDF::from(Self {
            kind,
            rows,
            keys,
            sig,
        }))
    }
}

impl WindowUDFImpl for Running {
    fn name(&self) -> &str {
        match self.kind {
            Kind::Max => "burrmill_running_max",
            Kind::Min => "burrmill_running_min",
            Kind::Sum => "burrmill_running_sum",
            Kind::Avg => "burrmill_running_avg",
            Kind::Count => "burrmill_running_count",
        }
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let mut out = arg_types.to_vec();
        if matches!(self.kind, Kind::Sum | Kind::Avg) && !out.is_empty() {
            out[0] = match &out[0] {
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                    DataType::Int64
                }
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                    DataType::UInt64
                }
                DataType::Decimal32(p, s) | DataType::Decimal64(p, s) => {
                    DataType::Decimal128(*p, *s)
                }
                t => t.clone(),
            };
        }
        Ok(out)
    }
    fn partition_evaluator(
        &self,
        _: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(Scan {
            kind: self.kind,
            rows: self.rows,
            keys: self.keys,
        }))
    }
    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> {
        let input = args.input_fields()[0].data_type();
        let (t, nullable) = match self.kind {
            Kind::Max | Kind::Min => (input.clone(), true),
            Kind::Sum => (
                match super::checked::sum_type(input) {
                    Some(t) => t,
                    None => input.clone(),
                },
                true,
            ),
            Kind::Avg => (DataType::Float64, true),
            Kind::Count => (DataType::Int64, false),
        };
        Ok(Arc::new(Field::new(args.name(), t, nullable)))
    }
}

/// Not bounded, so the planner hands it the whole sorted partition once.
#[derive(Debug)]
struct Scan {
    kind: Kind,
    rows: bool,
    keys: usize,
}

impl PartitionEvaluator for Scan {
    fn evaluate_all(&mut self, values: &[ArrayRef], num_rows: usize) -> Result<ArrayRef> {
        match self.kind {
            Kind::Max | Kind::Min => {
                let v = &values[0];
                let max = self.kind == Kind::Max;
                Ok(match v.data_type() {
                    DataType::Int32 => scan::<Int32Type>(v, max),
                    DataType::Int64 => scan::<Int64Type>(v, max),
                    DataType::UInt32 => scan::<UInt32Type>(v, max),
                    DataType::UInt64 => scan::<UInt64Type>(v, max),
                    DataType::Decimal128(..) => scan::<Decimal128Type>(v, max),
                    t => return exec_err!("running max/min has no fast path for {t}"),
                })
            }
            Kind::Sum | Kind::Avg => self.exact(values, num_rows),
            Kind::Count => self.count(values, num_rows),
        }
    }
}

/// The extreme so far at each row, NULL until the first non-null value, as `max`/`min` give.
fn scan<T: ArrowPrimitiveType>(v: &ArrayRef, max: bool) -> ArrayRef
where
    T::Native: PartialOrd,
{
    let v = v.as_primitive::<T>();
    let mut held: Option<T::Native> = None;
    let out: PrimitiveArray<T> = v
        .iter()
        .map(|x| {
            if let Some(x) = x {
                held = match held {
                    Some(h) if (max && h >= x) || (!max && h <= x) => Some(h),
                    _ => Some(x),
                };
            }
            held
        })
        .collect();
    Arc::new(out.with_data_type(v.data_type().clone()))
}

/// For a RANGE frame, whether each row is the last row of its peer group (an all-equal run of the
/// ORDER BY keys). The input is sorted, so peers are adjacent.
fn group_ends(values: &[ArrayRef], keys: usize, n: usize) -> Result<Vec<bool>> {
    let mut ends = vec![true; n];
    if keys == 0 {
        if n > 0 {
            ends.fill(false);
            ends[n - 1] = true;
        }
        return Ok(ends);
    }
    let fields: Vec<SortField> = values[1..1 + keys]
        .iter()
        .map(|a| SortField::new(a.data_type().clone()))
        .collect();
    let conv = RowConverter::new(fields)?;
    let rows = conv.convert_columns(&values[1..1 + keys])?;
    for (i, end) in ends.iter_mut().enumerate().take(n.saturating_sub(1)) {
        *end = rows.row(i) != rows.row(i + 1);
    }
    Ok(ends)
}

fn exec(msg: String) -> DataFusionError {
    DataFusionError::Execution(msg)
}

impl Scan {
    fn exact(&self, values: &[ArrayRef], n: usize) -> Result<ArrayRef> {
        let a = &values[0];
        let ends = match self.rows {
            true => None,
            false => Some(group_ends(values, self.keys, n)?),
        };
        let ends = ends.as_deref();
        match a.data_type() {
            DataType::Int64 => {
                self.scan_exact::<2, Int64Type>(a.as_primitive::<Int64Type>(), n, ends, 0)
            }
            DataType::UInt64 => {
                self.scan_exact::<2, UInt64Type>(a.as_primitive::<UInt64Type>(), n, ends, 0)
            }
            DataType::Decimal128(_, s) => self.scan_exact::<3, Decimal128Type>(
                a.as_primitive::<Decimal128Type>(),
                n,
                ends,
                *s,
            ),
            t => exec_err!("running sum/avg has no fast path for {t}"),
        }
    }

    fn scan_exact<const N: usize, T>(
        &self,
        a: &PrimitiveArray<T>,
        n: usize,
        ends: Option<&[bool]>,
        scale: i8,
    ) -> Result<ArrayRef>
    where
        T: ArrowPrimitiveType,
        T::Native: Copy + Into<i128>,
        [u64; N]: Limbs,
    {
        let sum_ty = DataType::Decimal128(38, scale);
        let name = match self.kind {
            Kind::Sum => "checked_sum",
            Kind::Avg => "checked_avg",
            _ => unreachable!(),
        };
        let mut acc = Wide::<N>::ZERO;
        let mut count: u64 = 0;
        let mut start = 0usize;
        let mut ints: Vec<Option<i128>> = Vec::with_capacity(n);
        let mut floats: Vec<Option<f64>> = Vec::with_capacity(n);
        let unit = 10f64.powi(i32::from(scale));
        for i in 0..n {
            if a.is_valid(i) {
                let v = Wide::from_i128(a.value(i).into());
                acc = acc
                    .checked_add(v)
                    .ok_or_else(|| exec(format!("{name}: running total left {} bits", N * 64)))?;
                count += 1;
            }
            if ends.is_none_or(|e| e[i]) {
                let len = i + 1 - start;
                if self.kind == Kind::Sum {
                    let value = if count == 0 {
                        None
                    } else {
                        match acc.to_i128() {
                            Some(x) if Decimal128Type::is_valid_decimal_precision(x, 38) => Some(x),
                            _ => {
                                return Err(super::errors::overflow(format!(
                                    "{name} overflow: exact result {acc} does not fit {sum_ty}"
                                )));
                            }
                        }
                    };
                    ints.extend(std::iter::repeat_n(value, len));
                } else {
                    let value = if count == 0 {
                        None
                    } else {
                        let sum = match acc.to_i128() {
                            Some(x) => super::doubles::decimal_to_double(x, 38, 0),
                            None => acc.to_string().parse::<f64>().unwrap_or(f64::NAN),
                        };
                        Some(sum / (count as f64 * unit))
                    };
                    floats.extend(std::iter::repeat_n(value, len));
                }
                start = i + 1;
            }
        }
        if self.kind == Kind::Sum {
            let out = Decimal128Array::from(ints).with_precision_and_scale(38, scale)?;
            Ok(Arc::new(out))
        } else {
            Ok(Arc::new(Float64Array::from(floats)))
        }
    }

    fn count(&self, values: &[ArrayRef], n: usize) -> Result<ArrayRef> {
        let a = &values[0];
        let ends = match self.rows {
            true => None,
            false => Some(group_ends(values, self.keys, n)?),
        };
        let ends = ends.as_deref();
        let mut out: Vec<i64> = Vec::with_capacity(n);
        let mut count: i64 = 0;
        let mut start = 0usize;
        for i in 0..n {
            if a.is_valid(i) {
                count += 1;
            }
            if ends.is_none_or(|e| e[i]) {
                let len = i + 1 - start;
                out.extend(std::iter::repeat_n(count, len));
                start = i + 1;
            }
        }
        Ok(Arc::new(Int64Array::from(out)))
    }
}

/// `max(x)` or `min(x)` over `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, of a type the scan
/// takes, as the one-pass function; and the same frame, `ROWS` or `RANGE`, for `sum`, `avg` and
/// `count`. Anything else is left as it is.
pub fn rewrite(mut wf: WindowFunction, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let kind = match &wf.fun {
        WindowFunctionDefinition::AggregateUDF(u) => match u.name() {
            "max" => Kind::Max,
            "min" => Kind::Min,
            "sum" => Kind::Sum,
            "avg" => Kind::Avg,
            "count" => Kind::Count,
            _ => return Ok(unchanged(wf)),
        },
        _ => return Ok(unchanged(wf)),
    };
    let f = &wf.params.window_frame;
    let unbounded_preceding =
        matches!(&f.start_bound, WindowFrameBound::Preceding(v) if v.is_null());
    let rows = f.units == WindowFrameUnits::Rows;
    let range = f.units == WindowFrameUnits::Range;
    if !unbounded_preceding
        || !matches!(f.end_bound, WindowFrameBound::CurrentRow)
        || !(rows || range)
        || wf.params.distinct
        || wf.params.filter.is_some()
        || wf.params.null_treatment.is_some()
    {
        return Ok(unchanged(wf));
    }
    match kind {
        Kind::Max | Kind::Min => {
            let fits = rows
                && wf.params.args.len() == 1
                && matches!(
                    wf.params.args[0].get_type(schema)?,
                    DataType::Int32
                        | DataType::Int64
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Decimal128(..)
                );
            if !fits {
                return Ok(unchanged(wf));
            }
            wf.fun = WindowFunctionDefinition::WindowUDF(Running::udwf(kind, true, 0));
        }
        Kind::Sum | Kind::Avg => {
            if wf.params.args.len() != 1
                || !matches!(
                    wf.params.args[0].get_type(schema)?,
                    DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Decimal32(..)
                        | DataType::Decimal64(..)
                        | DataType::Decimal128(..)
                )
            {
                return Ok(unchanged(wf));
            }
            let keys = append_order_keys(&mut wf, range);
            wf.fun = WindowFunctionDefinition::WindowUDF(Running::udwf(kind, rows, keys));
        }
        Kind::Count => {
            if wf.params.args.len() != 1 {
                return Ok(unchanged(wf));
            }
            let keys = append_order_keys(&mut wf, range);
            wf.fun = WindowFunctionDefinition::WindowUDF(Running::udwf(kind, rows, keys));
        }
    }
    Ok(Transformed::yes(Expr::WindowFunction(Box::new(wf))))
}

/// For a RANGE frame, the ORDER BY keys are evaluated again as trailing arguments, so the scan can
/// tell peer groups apart; a ROWS frame needs no keys. Returns how many were appended.
fn append_order_keys(wf: &mut WindowFunction, range: bool) -> usize {
    if !range {
        return 0;
    }
    let keys: Vec<Expr> = wf.params.order_by.iter().map(|o| o.expr.clone()).collect();
    wf.params.args.extend(keys);
    wf.params.order_by.len()
}

fn unchanged(wf: WindowFunction) -> Transformed<Expr> {
    Transformed::no(Expr::WindowFunction(Box::new(wf)))
}

#[cfg(test)]
mod tests {
    use arrow::array::Int64Array;

    use super::*;

    #[test]
    fn the_extreme_so_far_skips_nulls_and_starts_null() {
        let v: ArrayRef = Arc::new(Int64Array::from(vec![
            None,
            Some(3),
            None,
            Some(1),
            Some(5),
        ]));
        let max = Scan {
            kind: Kind::Max,
            rows: true,
            keys: 0,
        }
        .evaluate_all(&[Arc::clone(&v)], 5)
        .unwrap();
        let min = Scan {
            kind: Kind::Min,
            rows: true,
            keys: 0,
        }
        .evaluate_all(&[v], 5)
        .unwrap();
        assert_eq!(
            max.as_primitive::<Int64Type>().iter().collect::<Vec<_>>(),
            vec![None, Some(3), Some(3), Some(3), Some(5)]
        );
        assert_eq!(
            min.as_primitive::<Int64Type>().iter().collect::<Vec<_>>(),
            vec![None, Some(3), Some(3), Some(1), Some(1)]
        );
    }
}
