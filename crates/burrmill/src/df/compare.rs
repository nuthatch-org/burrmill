//! SIMD comparison of an integer, date or timestamp column with a literal (#668), for
//! [`super::progressive`]'s conjuncts.
//!
//! The loop is plain Rust that LLVM vectorises. Each comparison goes to a byte first and the bytes
//! are then packed into bits; arrow's kernel sets one bit at a time, which vectorises worse.
//! x86-64 has an SSE2 copy and an AVX2 one chosen at run time, aarch64 uses NEON, and wasm32 a
//! `simd128` copy. The last is per function, so the tab needs no build flag and arrow's own code
//! is compiled as before; turning the flag on for the whole build slowed some of arrow's kernels.
//!
//! [`pays`] says where it runs. Decimals gained nothing and floats compare in total order, so
//! both are left to arrow, as is every other shape.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, ArrowPrimitiveType, AsArray, BooleanArray};
use arrow::buffer::{BooleanBuffer, Buffer};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Int8Type, Int16Type, Int32Type, Int64Type, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow::record_batch::RecordBatch;
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{BinaryExpr, Column, Literal};

#[derive(Debug, Clone, Copy)]
enum Cmp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl Cmp {
    fn of(op: &Operator) -> Option<Self> {
        Some(match op {
            Operator::Eq => Self::Eq,
            Operator::NotEq => Self::NotEq,
            Operator::Lt => Self::Lt,
            Operator::LtEq => Self::LtEq,
            Operator::Gt => Self::Gt,
            Operator::GtEq => Self::GtEq,
            _ => return None,
        })
    }

    /// The operator with its sides exchanged, for `5 < x`.
    fn flipped(self) -> Self {
        match self {
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
            same => same,
        }
    }
}

/// `expr` over `batch`, if it compares a column with a literal of its type and [`compare`] is the
/// faster way to do it. `None` leaves it to `PhysicalExpr::evaluate`. A null in the column is null
/// in the answer.
pub(super) fn evaluate(expr: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> Option<BooleanArray> {
    let (array, op, value) = operands(expr, batch)?;
    if !pays(array.data_type().primitive_width()?) {
        return None;
    }
    compare(array, op, &value)
}

/// Whether the loop beats arrow's for values `width` bytes wide. NEON holds only two 64-bit
/// values and arrow was the faster there (0.096 against 0.120 ns a row on an M-series core). The
/// x86-64 cases are not measured: SSE2 has no 64-bit comparison, so those want AVX2.
fn pays(width: usize) -> bool {
    #[cfg(target_arch = "x86_64")]
    return width < 8 || std::arch::is_x86_feature_detected!("avx2");
    #[cfg(target_arch = "aarch64")]
    return width < 8;
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    return cfg!(target_arch = "wasm32") && width <= 8;
}

/// The column, operator and one-row literal of `expr`, the column put on the left.
fn operands<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    batch: &'a RecordBatch,
) -> Option<(&'a ArrayRef, Cmp, ArrayRef)> {
    let binary = expr.as_ref().downcast_ref::<BinaryExpr>()?;
    let op = Cmp::of(binary.op())?;
    let left: &dyn PhysicalExpr = binary.left().as_ref();
    let right: &dyn PhysicalExpr = binary.right().as_ref();
    let (column, literal, op) = match (
        left.downcast_ref::<Column>(),
        right.downcast_ref::<Literal>(),
    ) {
        (Some(column), Some(literal)) => (column, literal, op),
        _ => (
            right.downcast_ref::<Column>()?,
            left.downcast_ref::<Literal>()?,
            op.flipped(),
        ),
    };
    let array = batch.columns().get(column.index())?;
    let value = literal.value().to_array().ok()?;
    let same = value.data_type() == array.data_type() && !value.is_null(0);
    same.then_some((array, op, value))
}

fn compare(array: &ArrayRef, op: Cmp, value: &ArrayRef) -> Option<BooleanArray> {
    use DataType as D;
    use TimeUnit as U;
    Some(match array.data_type() {
        D::Int8 => primitive::<Int8Type>(array, op, value),
        D::Int16 => primitive::<Int16Type>(array, op, value),
        D::Int32 => primitive::<Int32Type>(array, op, value),
        D::Int64 => primitive::<Int64Type>(array, op, value),
        D::UInt8 => primitive::<UInt8Type>(array, op, value),
        D::UInt16 => primitive::<UInt16Type>(array, op, value),
        D::UInt32 => primitive::<UInt32Type>(array, op, value),
        D::UInt64 => primitive::<UInt64Type>(array, op, value),
        D::Date32 => primitive::<Date32Type>(array, op, value),
        D::Date64 => primitive::<Date64Type>(array, op, value),
        D::Timestamp(U::Second, _) => primitive::<TimestampSecondType>(array, op, value),
        D::Timestamp(U::Millisecond, _) => primitive::<TimestampMillisecondType>(array, op, value),
        D::Timestamp(U::Microsecond, _) => primitive::<TimestampMicrosecondType>(array, op, value),
        D::Timestamp(U::Nanosecond, _) => primitive::<TimestampNanosecondType>(array, op, value),
        _ => return None,
    })
}

fn primitive<T: ArrowPrimitiveType>(array: &ArrayRef, op: Cmp, value: &ArrayRef) -> BooleanArray {
    let array = array.as_primitive::<T>();
    let words = words(array.values(), op, value.as_primitive::<T>().value(0));
    let bits = BooleanBuffer::new(Buffer::from_vec(words), 0, array.len());
    BooleanArray::new(bits, array.nulls().cloned())
}

/// One bit per value, least significant first, which on a little-endian target is arrow's order.
fn words<T: Copy + PartialOrd>(values: &[T], op: Cmp, with: T) -> Vec<u64> {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: the CPU reports AVX2, the only feature `words_avx2` is compiled for beyond the
        // baseline.
        return unsafe { words_avx2(values, op, with) };
    }
    #[cfg(target_arch = "wasm32")]
    let words = words_simd128(values, op, with);
    #[cfg(not(target_arch = "wasm32"))]
    let words = words_baseline(values, op, with);
    words
}

#[cfg(target_arch = "wasm32")]
#[target_feature(enable = "simd128")]
fn words_simd128<T: Copy + PartialOrd>(values: &[T], op: Cmp, with: T) -> Vec<u64> {
    words_baseline(values, op, with)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
fn words_avx2<T: Copy + PartialOrd>(values: &[T], op: Cmp, with: T) -> Vec<u64> {
    words_baseline(values, op, with)
}

// `inline(always)` here and on `pack` is what puts the loop under the target feature of
// `words_avx2` or `words_simd128`.
#[inline(always)]
fn words_baseline<T: Copy + PartialOrd>(values: &[T], op: Cmp, with: T) -> Vec<u64> {
    match op {
        Cmp::Eq => pack(values, |x| x == with),
        Cmp::NotEq => pack(values, |x| x != with),
        Cmp::Lt => pack(values, |x| x < with),
        Cmp::LtEq => pack(values, |x| x <= with),
        Cmp::Gt => pack(values, |x| x > with),
        Cmp::GtEq => pack(values, |x| x >= with),
    }
}

#[inline(always)]
fn pack<T: Copy>(values: &[T], keep: impl Fn(T) -> bool) -> Vec<u64> {
    let mut words = Vec::with_capacity(values.len().div_ceil(64));
    let (blocks, rest) = values.as_chunks::<64>();
    for block in blocks {
        let mut bytes = [0u8; 64];
        for (byte, &x) in bytes.iter_mut().zip(block) {
            *byte = u8::from(keep(x));
        }
        let mut word = 0u64;
        for (i, eight) in bytes.as_chunks::<8>().0.iter().enumerate() {
            // Gathers the low bit of each of eight 0-or-1 bytes into the top byte.
            let gathered = u64::from_le_bytes(*eight).wrapping_mul(0x0102_0408_1020_4080) >> 56;
            word |= gathered << (8 * i);
        }
        words.push(word);
    }
    if !rest.is_empty() {
        let bits = rest.iter().enumerate();
        words.push(bits.fold(0, |word, (i, &x)| word | u64::from(keep(x)) << i));
    }
    words
}

#[cfg(test)]
mod tests {
    use arrow::array::{Datum, PrimitiveArray, Scalar};
    use arrow::compute::kernels::cmp;
    use arrow::datatypes::{Field, Schema};
    use arrow::error::ArrowError;
    use datafusion_common::ScalarValue;
    use datafusion_physical_expr::expressions::{col, lit};

    use super::*;

    const OPS: [Operator; 6] = [
        Operator::Eq,
        Operator::NotEq,
        Operator::Lt,
        Operator::LtEq,
        Operator::Gt,
        Operator::GtEq,
    ];

    fn arrow_says(op: Operator, left: &dyn Datum, right: &dyn Datum) -> BooleanArray {
        let answer: Result<BooleanArray, ArrowError> = match op {
            Operator::Eq => cmp::eq(left, right),
            Operator::NotEq => cmp::neq(left, right),
            Operator::Lt => cmp::lt(left, right),
            Operator::LtEq => cmp::lt_eq(left, right),
            Operator::Gt => cmp::gt(left, right),
            _ => cmp::gt_eq(left, right),
        };
        answer.unwrap()
    }

    fn batch_of(array: ArrayRef) -> RecordBatch {
        let field = Field::new("x", array.data_type().clone(), true);
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap()
    }

    fn binary(
        left: &Arc<dyn PhysicalExpr>,
        op: Operator,
        right: &Arc<dyn PhysicalExpr>,
    ) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(Arc::clone(left), op, Arc::clone(right)))
    }

    /// The kernel on every width, whatever [`pays`] says of this target.
    fn kernel(expr: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> Option<BooleanArray> {
        let (array, op, value) = operands(expr, batch)?;
        compare(array, op, &value)
    }

    /// Every operator, both orientations, against arrow's kernel, over `array` whole and sliced
    /// off a word boundary.
    fn agrees(array: ArrayRef, value: ScalarValue) {
        let lengths = [0, 1, 63, 64, 65, 127, 128, array.len()];
        for (offset, len) in [0, 3].into_iter().flat_map(|o| lengths.map(|l| (o, l))) {
            let array = array.slice(offset, len.min(array.len() - offset));
            let batch = batch_of(Arc::clone(&array));
            let x = col("x", &batch.schema()).unwrap();
            let literal = lit(value.clone());
            let scalar = Scalar::new(value.to_array().unwrap());
            for op in OPS {
                let got = kernel(&binary(&x, op, &literal), &batch).expect("a covered type");
                let want = arrow_says(op, &array, &scalar);
                assert_eq!(got, want, "x {op} {value}, offset {offset}, {len} rows");

                let got = kernel(&binary(&literal, op, &x), &batch).expect("a covered type");
                let want = arrow_says(op, &scalar, &array);
                assert_eq!(got, want, "{value} {op} x, offset {offset}, {len} rows");
            }
        }
    }

    /// Values at and between both ends of the type, every seventh one null when `nulls`.
    fn column<T: ArrowPrimitiveType>(
        min: T::Native,
        at: T::Native,
        max: T::Native,
        nulls: bool,
    ) -> PrimitiveArray<T> {
        let cycle = [min, at, max, at, min];
        PrimitiveArray::from_iter(
            (0..300)
                .map(|i| (!nulls || i % 7 != 0).then_some(cycle[(i * 3 + i / 11) % cycle.len()])),
        )
    }

    #[test]
    fn every_covered_type_agrees_with_arrow() {
        macro_rules! check {
            ($t:ty, $scalar:ident, $min:expr, $at:expr, $max:expr) => {
                for nulls in [false, true] {
                    for value in [$min, $at, $max] {
                        agrees(
                            Arc::new(column::<$t>($min, $at, $max, nulls)),
                            ScalarValue::$scalar(Some(value)),
                        );
                    }
                }
            };
        }
        check!(Int8Type, Int8, i8::MIN, -1, i8::MAX);
        check!(Int16Type, Int16, i16::MIN, -1, i16::MAX);
        check!(Int32Type, Int32, i32::MIN, -1, i32::MAX);
        check!(Int64Type, Int64, i64::MIN, -1, i64::MAX);
        check!(UInt8Type, UInt8, 0, 128, u8::MAX);
        check!(UInt16Type, UInt16, 0, 1 << 15, u16::MAX);
        check!(UInt32Type, UInt32, 0, 1 << 31, u32::MAX);
        check!(UInt64Type, UInt64, 0, 1 << 63, u64::MAX);
        check!(Date32Type, Date32, i32::MIN, 9_000, i32::MAX);
        check!(Date64Type, Date64, i64::MIN, 9_000, i64::MAX);
    }

    #[test]
    fn timestamps_agree_with_arrow_and_keep_their_zone() {
        let zone: Arc<str> = "+01:00".into();
        macro_rules! check {
            ($t:ty, $scalar:ident) => {
                let array = column::<$t>(i64::MIN, 5, i64::MAX, true).with_timezone("+01:00");
                agrees(
                    Arc::new(array),
                    ScalarValue::$scalar(Some(5), Some(Arc::clone(&zone))),
                );
            };
        }
        check!(TimestampSecondType, TimestampSecond);
        check!(TimestampMillisecondType, TimestampMillisecond);
        check!(TimestampMicrosecondType, TimestampMicrosecond);
        check!(TimestampNanosecondType, TimestampNanosecond);
    }

    /// Where the CPU has AVX2 `words` runs that copy; the baseline one still has to agree with it.
    #[test]
    fn the_dispatched_and_baseline_loops_agree() {
        let values: Vec<i64> = (0..1000).map(|i| (i * 7919) % 101 - 50).collect();
        for op in [Cmp::Eq, Cmp::NotEq, Cmp::Lt, Cmp::LtEq, Cmp::Gt, Cmp::GtEq] {
            let baseline = words_baseline(&values, op, 0);
            assert_eq!(words(&values, op, 0), baseline, "{op:?}");
        }
    }

    /// The widths a filter actually sends to the kernel here.
    #[test]
    fn evaluate_takes_only_the_widths_that_pay() {
        fn takes<T: ArrowPrimitiveType>(value: ScalarValue, zero: T::Native) -> bool {
            let batch = batch_of(Arc::new(column::<T>(zero, zero, zero, false)));
            let x = col("x", &batch.schema()).unwrap();
            evaluate(&binary(&x, Operator::Eq, &lit(value)), &batch).is_some()
        }
        let narrow = takes::<Int32Type>(ScalarValue::Int32(Some(0)), 0);
        assert_eq!(
            narrow,
            cfg!(any(
                target_arch = "x86_64",
                target_arch = "aarch64",
                target_arch = "wasm32"
            ))
        );
        let wide = takes::<Int64Type>(ScalarValue::Int64(Some(0)), 0);
        #[cfg(target_arch = "aarch64")]
        assert!(!wide);
        #[cfg(target_arch = "x86_64")]
        assert_eq!(wide, std::arch::is_x86_feature_detected!("avx2"));
        #[cfg(target_arch = "wasm32")]
        assert!(wide);
    }

    #[test]
    fn other_shapes_are_left_to_datafusion() {
        let ints = batch_of(Arc::new(column::<Int64Type>(0, 1, 2, false)));
        let x = col("x", &ints.schema()).unwrap();
        for expr in [
            binary(&x, Operator::Lt, &lit(ScalarValue::Int64(None))),
            binary(&x, Operator::Lt, &lit(1i32)),
            binary(&x, Operator::Lt, &x),
            binary(&x, Operator::Plus, &lit(1i64)),
            binary(&x, Operator::IsDistinctFrom, &lit(1i64)),
            Arc::clone(&x),
        ] {
            assert!(kernel(&expr, &ints).is_none(), "{expr}");
        }

        let floats = batch_of(Arc::new(arrow::array::Float64Array::from(vec![f64::NAN])));
        let x = col("x", &floats.schema()).unwrap();
        assert!(kernel(&binary(&x, Operator::Gt, &lit(0.0f64)), &floats).is_none());
    }
}
