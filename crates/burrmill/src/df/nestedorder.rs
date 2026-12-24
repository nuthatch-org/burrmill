//! `<`, `>`, `<=`, `>=` and `BETWEEN` between structs or lists, as DuckDB orders them: a NULL
//! inside one (a field, an element) sorts after every value, so `{'x': NULL} > {'x': 0}` and
//! `[1, NULL] > [1, 2]`. DataFusion compares nested values with Arrow's comparator at its default
//! options, which put such a NULL first and answer the opposite. A NULL struct or list itself still
//! makes the comparison NULL. Equality is the same either way and is left alone.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, UInt32Array, make_comparator, new_null_array};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute::{SortOptions, take};
use arrow::datatypes::DataType;
use datafusion_common::tree_node::Transformed;
use datafusion_common::{DFSchema, Result, ScalarValue, exec_err};
use datafusion_expr::expr::{Between, ScalarFunction, WindowFunctionDefinition};
use datafusion_expr::function::AccumulatorArgs;
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, BinaryExpr, ColumnarValue, Expr, ExprSchemable,
    Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

/// Whether DuckDB's order of `t` differs from Arrow's default: a type with values nested in it.
fn nested(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Struct(_)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(..)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
    )
}

/// `burrmill_nested_lt(a, b)` and its kin: one ordering comparison of two nested values of one
/// type, nested NULLs last.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct NestedOrder {
    op: Operator,
    name: &'static str,
    sig: Signature,
}

impl NestedOrder {
    fn udf(op: Operator) -> Option<Arc<ScalarUDF>> {
        let name = match op {
            Operator::Lt => "burrmill_nested_lt",
            Operator::LtEq => "burrmill_nested_lteq",
            Operator::Gt => "burrmill_nested_gt",
            Operator::GtEq => "burrmill_nested_gteq",
            _ => return None,
        };
        Some(Arc::new(ScalarUDF::from(Self {
            op,
            name,
            sig: Signature::any(2, Volatility::Immutable),
        })))
    }
}

impl ScalarUDFImpl for NestedOrder {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let [l, r] = arrays.as_slice() else {
            return exec_err!("{} takes two arguments", self.name);
        };
        if l.len() != r.len() {
            return exec_err!("{}: arguments of different lengths", self.name);
        }
        let cmp = make_comparator(
            l.as_ref(),
            r.as_ref(),
            SortOptions {
                descending: false,
                nulls_first: false,
            },
        )?;
        let op = self.op;
        let values = BooleanBuffer::collect_bool(l.len(), |i| {
            let o = cmp(i, i);
            match op {
                Operator::Lt => o.is_lt(),
                Operator::LtEq => o.is_le(),
                Operator::Gt => o.is_gt(),
                _ => o.is_ge(),
            }
        });
        let out = BooleanArray::new(values, NullBuffer::union(l.nulls(), r.nulls()));
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(Arc::new(out)))
        }
    }
}

fn call(op: Operator, l: Expr, r: Expr) -> Option<Expr> {
    NestedOrder::udf(op).map(|f| Expr::ScalarFunction(ScalarFunction::new_udf(f, vec![l, r])))
}

/// Whether `t` is a struct, or a list that holds one: DataFusion's `min` and `max` of those put a
/// NULL inside before the values. Its lists of scalars already order as DuckDB's.
fn holds_struct(t: &DataType) -> bool {
    match t {
        DataType::Struct(_) => true,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            holds_struct(f.data_type())
        }
        _ => false,
    }
}

/// `burrmill_nested_min` and `burrmill_nested_max`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct NestedExtreme {
    max: bool,
    sig: Signature,
}

impl NestedExtreme {
    /// What `func`, over arguments `args`, becomes if it is a `min` or `max` to replace.
    fn of(func: &AggregateUDF, args: &[Expr], schema: &DFSchema) -> Result<Option<AggregateUDF>> {
        let ([arg], max @ ("min" | "max")) = (args, func.name()) else {
            return Ok(None);
        };
        if !holds_struct(&arg.get_type(schema)?) {
            return Ok(None);
        }
        Ok(Some(AggregateUDF::from(Self {
            max: max == "max",
            sig: Signature::any(1, Volatility::Immutable),
        })))
    }
}

impl AggregateUDFImpl for NestedExtreme {
    fn name(&self) -> &str {
        if self.max {
            "burrmill_nested_max"
        } else {
            "burrmill_nested_min"
        }
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(args[0].clone())
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(Extreme {
            wanted: self.wanted(),
            held: new_null_array(args.return_field.data_type(), 1),
        }))
    }
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(Sliding {
            wanted: self.wanted(),
            none: new_null_array(args.return_field.data_type(), 1),
            candidates: VecDeque::new(),
            added: 0,
            retracted: 0,
        }))
    }
}

impl NestedExtreme {
    fn wanted(&self) -> Ordering {
        if self.max {
            Ordering::Greater
        } else {
            Ordering::Less
        }
    }
}

/// The extreme of a frame that rows leave as well as enter: each row that can still be the answer,
/// the best first, with its place among the rows that entered.
#[derive(Debug)]
struct Sliding {
    wanted: Ordering,
    none: ArrayRef,
    candidates: VecDeque<(u64, ArrayRef)>,
    added: u64,
    retracted: u64,
}

impl Accumulator for Sliding {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = &values[0];
        for i in 0..values.len() {
            if values.is_null(i) {
                continue;
            }
            // A copy, so the batch is not held for one row of it.
            let row = take(values, &UInt32Array::from(vec![i as u32]), None)?;
            while let Some((_, last)) = self.candidates.back() {
                if make_comparator(last, &row, NULLS_GREATEST)?(0, 0) == self.wanted {
                    break;
                }
                self.candidates.pop_back();
            }
            self.candidates.push_back((self.added, row));
            self.added += 1;
        }
        Ok(())
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        // Rows leave in the order they entered.
        self.retracted += (values[0].len() - values[0].null_count()) as u64;
        while self
            .candidates
            .front()
            .is_some_and(|(at, _)| *at < self.retracted)
        {
            self.candidates.pop_front();
        }
        Ok(())
    }
    fn supports_retract_batch(&self) -> bool {
        true
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let best = self.candidates.front().map_or(&self.none, |(_, row)| row);
        ScalarValue::try_from_array(best, 0)
    }
    fn size(&self) -> usize {
        let held: usize = self
            .candidates
            .iter()
            .map(|(_, row)| row.get_array_memory_size())
            .sum();
        size_of_val(self) + held
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }
}

/// The extreme so far, as one row.
#[derive(Debug)]
struct Extreme {
    wanted: Ordering,
    held: ArrayRef,
}

/// Nested NULLs after every value, as DuckDB orders them.
const NULLS_GREATEST: SortOptions = SortOptions {
    descending: false,
    nulls_first: false,
};

impl Accumulator for Extreme {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = &values[0];
        let within = make_comparator(values, values, NULLS_GREATEST)?;
        let mut best = None;
        for i in 0..values.len() {
            if values.is_valid(i) && best.is_none_or(|b| within(i, b) == self.wanted) {
                best = Some(i);
            }
        }
        let Some(best) = best else {
            return Ok(());
        };
        let beats = self.held.is_null(0)
            || make_comparator(values, &self.held, NULLS_GREATEST)?(best, 0) == self.wanted;
        if beats {
            // A copy, so the batch is not held for one row of it.
            self.held = take(values, &UInt32Array::from(vec![best as u32]), None)?;
        }
        Ok(())
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        ScalarValue::try_from_array(&self.held, 0)
    }
    fn size(&self) -> usize {
        size_of_val(self) + self.held.get_array_memory_size()
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }
}

/// `min` or `max` of structs, rewritten to [`NestedExtreme`].
pub fn nested_extreme(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    match e {
        Expr::AggregateFunction(mut a) => {
            match NestedExtreme::of(&a.func, &a.params.args, schema)? {
                Some(f) => {
                    a.func = Arc::new(f);
                    Ok(Transformed::yes(Expr::AggregateFunction(a)))
                }
                None => Ok(Transformed::no(Expr::AggregateFunction(a))),
            }
        }
        Expr::WindowFunction(mut w) => {
            if let WindowFunctionDefinition::AggregateUDF(u) = &w.fun
                && let Some(f) = NestedExtreme::of(u, &w.params.args, schema)?
            {
                w.fun = WindowFunctionDefinition::AggregateUDF(Arc::new(f));
                return Ok(Transformed::yes(Expr::WindowFunction(w)));
            }
            Ok(Transformed::no(Expr::WindowFunction(w)))
        }
        e => Ok(Transformed::no(e)),
    }
}

/// An ordering comparison or `BETWEEN` of nested values, rewritten to [`NestedOrder`]. Runs once
/// types are coerced, so both sides have one type.
pub fn nested_order(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    match e {
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(
                op,
                Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
            ) && nested(&left.get_type(schema)?)
                && nested(&right.get_type(schema)?) =>
        {
            Ok(Transformed::yes(
                call(op, *left, *right).expect("an ordering operator"),
            ))
        }
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) if nested(&expr.get_type(schema)?)
            && nested(&low.get_type(schema)?)
            && nested(&high.get_type(schema)?) =>
        {
            let both = Expr::and(
                call(Operator::GtEq, (*expr).clone(), *low).expect("an ordering operator"),
                call(Operator::LtEq, *expr, *high).expect("an ordering operator"),
            );
            Ok(Transformed::yes(if negated {
                Expr::Not(Box::new(both))
            } else {
                both
            }))
        }
        e => Ok(Transformed::no(e)),
    }
}
