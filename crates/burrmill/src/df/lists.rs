//! DuckDB's list functions where DataFusion's differ.
//!
//! `list_reduce(list, lambda acc, x: ...)` DataFusion does not have. The accumulator starts at the first element and the lambda folds in the rest in list order, so
//! a DOUBLE fold rounds exactly as DuckDB's does. Each step is one batch evaluation of the lambda
//! over every row still holding elements: rows are ordered longest first, which keeps those rows
//! a prefix and each step a slice. A NULL list is NULL, an empty one refuses as DuckDB does, and
//! the lambda's result is cast back to the element type, as DuckDB casts it.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, UInt32Array};
use arrow::compute::{cast, concat, take, take_arrays};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use datafusion_expr::type_coercion::binary::type_union_resolution;
use datafusion_expr::{
    ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDF, HigherOrderUDFImpl, LambdaParametersProgress, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, ValueOrLambda, Volatility,
};

/// `list_prepend(x, list)` and `list_append(list, x)` with `x` and the elements unified the way
/// a list literal unifies them. DataFusion finds that type and then refuses to cast a struct to
/// it, so `list_prepend({'k': 'a'}, list({'k': text_column}))` failed on `Utf8` against `Utf8View`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ElementAndList {
    sig: Signature,
    inner: Arc<ScalarUDF>,
    element_first: bool,
}

impl ElementAndList {
    pub fn udf(inner: Arc<ScalarUDF>, element_first: bool) -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self {
            sig: Signature::user_defined(Volatility::Immutable),
            inner,
            element_first,
        }))
    }
}

impl ScalarUDFImpl for ElementAndList {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        let [a, b] = args else {
            return plan_err!("{} takes an element and a list", self.name());
        };
        let (x, list) = if self.element_first { (a, b) } else { (b, a) };
        let (e, large) = match list {
            DataType::List(f) | DataType::ListView(f) | DataType::FixedSizeList(f, _) => {
                (f.data_type().clone(), false)
            }
            DataType::LargeList(f) | DataType::LargeListView(f) => (f.data_type().clone(), true),
            DataType::Null => (DataType::Null, false),
            other => return plan_err!("{} expected a list, got {other}", self.name()),
        };
        let Some(u) = type_union_resolution(&[x.clone(), e.clone()]) else {
            return plan_err!("{} cannot combine {x} with a list of {e}", self.name());
        };
        let field = Arc::new(Field::new_list_field(u.clone(), true));
        let list = if large {
            DataType::LargeList(field)
        } else {
            DataType::List(field)
        };
        Ok(if self.element_first {
            vec![u, list]
        } else {
            vec![list, u]
        })
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        self.inner.return_type(args)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ListReduce {
    signature: HigherOrderSignature,
    aliases: Vec<String>,
}

impl ListReduce {
    pub fn udf() -> Arc<HigherOrderUDF> {
        Arc::new(HigherOrderUDF::new_from_impl(Self {
            signature: HigherOrderSignature::exact(
                vec![ValueOrLambda::Value(()), ValueOrLambda::Lambda(())],
                Volatility::Immutable,
            ),
            aliases: vec!["array_reduce".into(), "reduce".into()],
        }))
    }
}

fn element(list: &DataType) -> Result<&FieldRef> {
    match list {
        DataType::List(f) | DataType::LargeList(f) => Ok(f),
        other => plan_err!("list_reduce expected a list, got {other}"),
    }
}

/// Offsets of a List or LargeList, relative to its (possibly sliced) values.
fn bounds(list: &ArrayRef) -> Result<(ArrayRef, Vec<(usize, usize)>)> {
    fn of<O: arrow::array::OffsetSizeTrait>(
        l: &arrow::array::GenericListArray<O>,
    ) -> (ArrayRef, Vec<(usize, usize)>) {
        let o = l.value_offsets();
        let base = o[0].as_usize();
        let end = o[o.len() - 1].as_usize();
        let values = l.values().slice(base, end - base);
        let b = o
            .windows(2)
            .map(|w| (w[0].as_usize() - base, w[1].as_usize() - base))
            .collect();
        (values, b)
    }
    match list.data_type() {
        DataType::List(_) => Ok(of(list.as_list::<i32>())),
        DataType::LargeList(_) => Ok(of(list.as_list::<i64>())),
        other => exec_err!("list_reduce expected a list, got {other}"),
    }
}

impl HigherOrderUDFImpl for ListReduce {
    fn name(&self) -> &str {
        "list_reduce"
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [list] = arg_types else {
            return plan_err!("list_reduce takes a list and a lambda");
        };
        Ok(vec![match list {
            DataType::List(_) | DataType::LargeList(_) => list.clone(),
            DataType::FixedSizeList(f, _) | DataType::ListView(f) => DataType::List(Arc::clone(f)),
            DataType::LargeListView(f) => DataType::LargeList(Arc::clone(f)),
            other => return plan_err!("list_reduce expected a list, got {other}"),
        }])
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        let [ValueOrLambda::Value(list), ValueOrLambda::Lambda(_)] = fields else {
            return plan_err!("list_reduce takes a list and a lambda");
        };
        let e = element(list.data_type())?;
        let acc = Arc::new(e.as_ref().clone().with_nullable(true));
        Ok(LambdaParametersProgress::Complete(vec![vec![
            acc,
            Arc::clone(e),
        ]]))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let [ValueOrLambda::Value(list), ValueOrLambda::Lambda(_)] = args.arg_fields else {
            return plan_err!("list_reduce takes a list and a lambda");
        };
        let e = element(list.data_type())?;
        Ok(Arc::new(Field::new("", e.data_type().clone(), true)))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let [ValueOrLambda::Value(list), ValueOrLambda::Lambda(lambda)] = args.args.as_slice()
        else {
            return plan_err!("list_reduce takes a list and a lambda");
        };
        let out = args.return_type().clone();
        let list = list.to_array(args.number_rows)?;
        let (values, bounds) = bounds(&list)?;

        let mut rows: Vec<u32> = Vec::new();
        for (r, &(s, e)) in bounds.iter().enumerate() {
            if list.is_null(r) {
                continue;
            }
            if s == e {
                return exec_err!("Cannot perform list_reduce on an empty input list");
            }
            rows.push(r as u32);
        }
        rows.sort_by_key(|&r| {
            let (s, e) = bounds[r as usize];
            std::cmp::Reverse(e - s)
        });
        let at = |k: usize, step: usize| -> UInt32Array {
            rows[..k]
                .iter()
                .map(|&r| (bounds[r as usize].0 + step) as u32)
                .collect()
        };

        // Rows finish shortest first, from the end of `rows`; `done` collects them in that order.
        let mut acc = cast(&take(&values, &at(rows.len(), 0), None)?, &out)?;
        let mut done: Vec<ArrayRef> = Vec::new();
        let mut live = rows.len();
        let mut step = 1;
        while live > 0 {
            let k = rows[..live].partition_point(|&r| {
                let (s, e) = bounds[r as usize];
                e - s > step
            });
            if k < live {
                done.push(acc.slice(k, live - k));
            }
            if k == 0 {
                break;
            }
            let a = acc.slice(0, k);
            let x = take(&values, &at(k, step), None)?;
            let ids: UInt32Array = rows[..k].iter().copied().collect();
            let next = lambda
                .evaluate(
                    &[&|| Ok(Arc::clone(&a)), &|| Ok(Arc::clone(&x))],
                    |captured| Ok(take_arrays(captured, &ids, None)?),
                )?
                .into_array(k)?;
            acc = if next.data_type() == &out {
                next
            } else {
                cast(&next, &out)?
            };
            live = k;
            step += 1;
        }

        let finished: Vec<&dyn Array> = done.iter().rev().map(|a| a.as_ref()).collect();
        let sorted = if finished.is_empty() {
            arrow::array::new_empty_array(&out)
        } else {
            concat(&finished)?
        };
        let mut position = vec![None; args.number_rows];
        for (i, &r) in rows.iter().enumerate() {
            position[r as usize] = Some(i as u32);
        }
        Ok(ColumnarValue::Array(take(
            &sorted,
            &UInt32Array::from(position),
            None,
        )?))
    }
}

/// `list_min` and `list_max` with a NULL list NULL, as DuckDB has it; DataFusion's refuse the type.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ListExtreme {
    sig: Signature,
    inner: Arc<ScalarUDF>,
}

impl ListExtreme {
    pub fn udf(inner: Arc<ScalarUDF>) -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self {
            sig: Signature::user_defined(Volatility::Immutable),
            inner,
        }))
    }
}

impl ScalarUDFImpl for ListExtreme {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [DataType::Null | DataType::List(_) | DataType::LargeList(_)] => Ok(args.to_vec()),
            [DataType::FixedSizeList(f, _)] => Ok(vec![DataType::List(Arc::clone(f))]),
            [other] => plan_err!("{} does not support type {other}", self.name()),
            _ => plan_err!("{} takes one list", self.name()),
        }
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [DataType::Null] => Ok(DataType::Null),
            _ => self.inner.return_type(args),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match args.args.first().map(|a| a.data_type()) {
            Some(DataType::Null) => Ok(ColumnarValue::Scalar(ScalarValue::Null)),
            _ => self.inner.invoke_with_args(args),
        }
    }
}

/// `list_sum` as DuckDB's `sum` over the elements: integers and decimals sum exactly to a
/// 38-digit decimal (HUGEINT here) and refuse past it, where DataFusion's sums every list as a
/// DOUBLE. Any other element type is left to DataFusion's.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ListSum {
    sig: Signature,
    inner: Arc<ScalarUDF>,
}

impl ListSum {
    pub fn udf(inner: Arc<ScalarUDF>) -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self {
            sig: Signature::user_defined(Volatility::Immutable),
            inner,
        }))
    }
}

/// The scale of a list's exact sum, or `None` where DataFusion's DOUBLE sum stands.
fn exact_scale(list: &DataType) -> Option<i8> {
    let e = match list {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => f.data_type(),
        _ => return None,
    };
    match e {
        t if t.is_integer() => Some(0),
        DataType::Decimal128(_, s) => Some(*s),
        _ => None,
    }
}

impl ScalarUDFImpl for ListSum {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        match args {
            [l @ (DataType::List(_) | DataType::LargeList(_))] if exact_scale(l).is_some() => {
                Ok(args.to_vec())
            }
            [l @ DataType::FixedSizeList(f, _)] if exact_scale(l).is_some() => {
                Ok(vec![DataType::List(Arc::clone(f))])
            }
            _ => self.inner.coerce_types(args),
        }
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args.first().and_then(exact_scale) {
            Some(s) => Ok(DataType::Decimal128(38, s)),
            None => self.inner.return_type(args),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(scale) = args.args.first().and_then(|a| exact_scale(&a.data_type())) else {
            return self.inner.invoke_with_args(args);
        };
        let list = args.args[0].to_array(args.number_rows)?;
        let (values, rows) = bounds(&list)?;
        let values = cast(&values, &DataType::Decimal128(38, scale))?;
        let values = values.as_primitive::<arrow::datatypes::Decimal128Type>();
        const LIMIT: i128 = 10i128.pow(38);
        let mut out = arrow::array::Decimal128Builder::with_capacity(rows.len());
        for (i, (start, end)) in rows.into_iter().enumerate() {
            let mut sum: Option<i128> = None;
            for j in (start..end).filter(|&j| values.is_valid(j)) {
                let s = sum.unwrap_or(0).saturating_add(values.value(j));
                if s <= -LIMIT || s >= LIMIT {
                    return exec_err!(
                        "Out of Range Error: list_sum does not fit DECIMAL(38,{scale})"
                    );
                }
                sum = Some(s);
            }
            out.append_option(sum.filter(|_| list.is_valid(i)));
        }
        Ok(ColumnarValue::Array(Arc::new(
            out.finish().with_precision_and_scale(38, scale)?,
        )))
    }
}

/// What [`Amended`] changes about the function it wraps.
#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
pub enum Amend {
    /// `list_distinct` drops NULL, as DuckDB's does; DataFusion's keeps one.
    DistinctWithoutNull,
    /// `array_to_string(list, NULL)` joins with `,`, as DuckDB's `string_agg` does; DataFusion's
    /// is NULL.
    NullSeparatorIsComma,
    /// `array_distance(l, r)` refuses a NULL element in either list, as DuckDB's does.
    NoNullElements,
    /// `flatten` of a list whose elements are not lists is no function DuckDB has.
    NestedOnly,
    /// `list_concat` of lists that are all NULL in a row is an empty list in DuckDB; DataFusion's
    /// returns NULL for it. An untyped all-NULL call stays NULL, as DuckDB's does.
    NullsAsEmpty,
}

/// A DataFusion list function with one of DuckDB's differences [`Amend`]ed, under its own names
/// and signature.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Amended {
    inner: Arc<ScalarUDF>,
    amend: Amend,
}

impl Amended {
    /// [`Amend::NestedOnly`]: a `flatten` of a list that holds no lists.
    fn check(&self, args: &[DataType]) -> Result<()> {
        if self.amend == Amend::NestedOnly
            && let [DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _)] =
                args
            && !matches!(
                f.data_type(),
                DataType::Null
                    | DataType::List(_)
                    | DataType::LargeList(_)
                    | DataType::FixedSizeList(..)
            )
        {
            return datafusion_common::plan_err!(
                "Binder Error: No function matches the given name and argument types '{}({})'",
                self.inner.name(),
                args[0]
            );
        }
        Ok(())
    }

    pub fn udf(inner: Arc<ScalarUDF>, amend: Amend) -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self { inner, amend }))
    }
}

impl ScalarUDFImpl for Amended {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        self.check(args)?;
        self.inner.coerce_types(args)
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        self.check(args)?;
        self.inner.return_type(args)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let types: Vec<DataType> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        self.check(&types)?;
        self.inner.return_field_from_args(args)
    }
    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match self.amend {
            Amend::NestedOnly => self.inner.invoke_with_args(args),
            Amend::DistinctWithoutNull => match self.inner.invoke_with_args(args)? {
                ColumnarValue::Array(a) => Ok(ColumnarValue::Array(without_nulls(&a)?)),
                ColumnarValue::Scalar(s) => Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &without_nulls(&s.to_array()?)?,
                    0,
                )?)),
            },
            Amend::NoNullElements => {
                for (a, side) in args.args.iter().zip(["left", "right"]) {
                    let a = match a {
                        ColumnarValue::Array(a) => Arc::clone(a),
                        ColumnarValue::Scalar(s) => s.to_array()?,
                    };
                    if list_has_null_element(&a) {
                        return datafusion_common::exec_err!(
                            "Invalid Input Error: {side} argument can not contain NULL values"
                        );
                    }
                }
                self.inner.invoke_with_args(args)
            }
            Amend::NullSeparatorIsComma => {
                if let Some(sep) = args.args.get_mut(1) {
                    *sep = comma_for_null(sep)?;
                }
                self.inner.invoke_with_args(args)
            }
            Amend::NullsAsEmpty => match self.inner.invoke_with_args(args)? {
                ColumnarValue::Array(a) => Ok(ColumnarValue::Array(nulls_as_empty_lists(&a)?)),
                ColumnarValue::Scalar(s) => Ok(ColumnarValue::Scalar(nulls_as_empty_scalar(s)?)),
            },
        }
    }
}

/// A list in `a`, in a row that is not NULL, holds a NULL element.
fn list_has_null_element(a: &ArrayRef) -> bool {
    use arrow::array::AsArray;
    let rows: Box<dyn Iterator<Item = Option<ArrayRef>> + '_> = match a.data_type() {
        DataType::List(_) => Box::new(a.as_list::<i32>().iter()),
        DataType::LargeList(_) => Box::new(a.as_list::<i64>().iter()),
        DataType::FixedSizeList(..) => Box::new(a.as_fixed_size_list().iter()),
        _ => return false,
    };
    rows.flatten().any(|row| row.null_count() > 0)
}

/// `sep` with each NULL a `,`, in the type it has (`Utf8` for an untyped NULL).
fn comma_for_null(sep: &ColumnarValue) -> Result<ColumnarValue> {
    Ok(match sep {
        ColumnarValue::Scalar(s) if s.is_null() => {
            let t = match s.data_type() {
                DataType::Null => DataType::Utf8,
                t => t,
            };
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(",".into())).cast_to(&t)?)
        }
        ColumnarValue::Array(a) if a.null_count() > 0 => {
            let t = match a.data_type() {
                DataType::Null => DataType::Utf8,
                t => t.clone(),
            };
            let text = cast(a, &DataType::Utf8)?;
            let filled: arrow::array::StringArray = text
                .as_string::<i32>()
                .iter()
                .map(|v| Some(v.unwrap_or(",")))
                .collect();
            ColumnarValue::Array(cast(&filled, &t)?)
        }
        other => other.clone(),
    })
}

/// Each NULL list row as an empty list; anything not a list as it was.
fn nulls_as_empty_lists(a: &ArrayRef) -> Result<ArrayRef> {
    if a.null_count() == 0 {
        return Ok(Arc::clone(a));
    }
    fn fill<O: arrow::array::OffsetSizeTrait>(
        l: &arrow::array::GenericListArray<O>,
    ) -> Result<ArrayRef> {
        let (DataType::List(f) | DataType::LargeList(f)) = l.data_type() else {
            unreachable!("a GenericListArray is a list")
        };
        let o = l.value_offsets();
        let base = o[0].as_usize();
        let end = o[o.len() - 1].as_usize();
        let values = l.values().slice(base, end - base);
        let mut offsets = Vec::with_capacity(l.len() + 1);
        offsets.push(O::usize_as(0));
        let (mut total, mut contiguous) = (0usize, true);
        for i in 0..l.len() {
            let (s, e) = (o[i].as_usize() - base, o[i + 1].as_usize() - base);
            if l.is_null(i) {
                contiguous &= s == e;
            } else {
                contiguous &= s == total;
                total = e;
            }
            offsets.push(O::usize_as(total));
        }
        let values = if contiguous {
            values.slice(0, total)
        } else {
            let mut parts: Vec<&dyn Array> = Vec::new();
            let mut kept: Vec<ArrayRef> = Vec::new();
            for i in 0..l.len() {
                if l.is_null(i) {
                    continue;
                }
                let (s, e) = (o[i].as_usize() - base, o[i + 1].as_usize() - base);
                if s < e {
                    kept.push(values.slice(s, e - s));
                }
            }
            parts.extend(kept.iter().map(|p| p.as_ref()));
            if parts.is_empty() {
                arrow::array::new_empty_array(f.data_type())
            } else {
                concat(&parts)?
            }
        };
        Ok(Arc::new(arrow::array::GenericListArray::<O>::try_new(
            Arc::clone(f),
            arrow::buffer::OffsetBuffer::new(offsets.into()),
            values,
            None,
        )?))
    }
    match a.data_type() {
        DataType::List(_) => fill(a.as_list::<i32>()),
        DataType::LargeList(_) => fill(a.as_list::<i64>()),
        _ => Ok(Arc::clone(a)),
    }
}

/// A NULL list scalar as an empty list of its type; anything else as it was.
fn nulls_as_empty_scalar(s: ScalarValue) -> Result<ScalarValue> {
    if !s.is_null() {
        return Ok(s);
    }
    fn empty<O: arrow::array::OffsetSizeTrait>(
        l: &arrow::array::GenericListArray<O>,
    ) -> Result<ArrayRef> {
        let (DataType::List(f) | DataType::LargeList(f)) = l.data_type() else {
            unreachable!("a GenericListArray is a list")
        };
        let values = arrow::array::new_empty_array(f.data_type());
        Ok(Arc::new(arrow::array::GenericListArray::<O>::try_new(
            Arc::clone(f),
            arrow::buffer::OffsetBuffer::new(vec![O::usize_as(0), O::usize_as(0)].into()),
            values,
            None,
        )?))
    }
    Ok(match &s {
        ScalarValue::List(l) => ScalarValue::List(Arc::new(
            empty(l.as_ref())?
                .as_any()
                .downcast_ref::<arrow::array::ListArray>()
                .expect("a ListArray")
                .clone(),
        )),
        ScalarValue::LargeList(l) => ScalarValue::LargeList(Arc::new(
            empty(l.as_ref())?
                .as_any()
                .downcast_ref::<arrow::array::LargeListArray>()
                .expect("a LargeListArray")
                .clone(),
        )),
        _ => s,
    })
}

/// Each list of `a` with its NULL elements dropped; anything not a list as it was.
fn without_nulls(a: &ArrayRef) -> Result<ArrayRef> {
    fn drop_nulls<O: arrow::array::OffsetSizeTrait>(
        l: &arrow::array::GenericListArray<O>,
    ) -> Result<ArrayRef> {
        let offsets = l.value_offsets();
        let start = offsets[0].as_usize();
        let values = l
            .values()
            .slice(start, offsets[offsets.len() - 1].as_usize() - start);
        let valid = values.logical_nulls();
        let keep = |j: usize| valid.as_ref().is_none_or(|n| n.is_valid(j));
        let mask: arrow::array::BooleanArray = (0..values.len()).map(|j| Some(keep(j))).collect();
        let kept = arrow::compute::filter(&values, &mask)?;
        let mut out = Vec::with_capacity(offsets.len());
        out.push(O::usize_as(0));
        let mut n = 0;
        for w in offsets.windows(2) {
            n += (w[0].as_usize()..w[1].as_usize())
                .filter(|&j| keep(j - start))
                .count();
            out.push(O::usize_as(n));
        }
        let (DataType::List(f) | DataType::LargeList(f)) = l.data_type() else {
            unreachable!("a GenericListArray is a list")
        };
        Ok(Arc::new(arrow::array::GenericListArray::<O>::try_new(
            Arc::clone(f),
            arrow::buffer::OffsetBuffer::new(out.into()),
            kept,
            l.nulls().cloned(),
        )?))
    }
    match a.data_type() {
        DataType::List(_) => drop_nulls(a.as_list::<i32>()),
        DataType::LargeList(_) => drop_nulls(a.as_list::<i64>()),
        _ => Ok(Arc::clone(a)),
    }
}
