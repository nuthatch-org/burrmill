//! A single necessary condition for a match, shared by all probe partitions.
//! Until every build partition reaches EOF the condition is true.
use std::collections::{HashSet, VecDeque};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, OnceLock};

use arrow::array::{
    Array, BooleanArray, DictionaryArray, Int32Array, Int64Array, LargeStringArray, StringArray,
    StringViewArray,
};
use arrow::datatypes::{DataType, Int32Type, Int64Type, Schema};
use arrow::record_batch::RecordBatch;
use datafusion_common::Result;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::ColumnarValue;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::StreamExt;
use parquet::bloom_filter::Sbbf;

const EXACT: usize = 10_000;
const BYTES: usize = 8 << 20;

#[derive(Debug)]
enum Keys {
    Small(HashSet<i64>),
    Dense {
        first: i64,
        words: VecDeque<u64>,
    },
    Sparse(Sbbf),
    /// Byte-identical string keys, exact up to [`EXACT`] distinct values.
    SmallBytes(HashSet<Vec<u8>>),
    SparseBytes(Sbbf),
}

impl Keys {
    fn new() -> Self {
        Self::Small(HashSet::new())
    }

    fn new_bytes() -> Self {
        Self::SmallBytes(HashSet::new())
    }

    fn insert(&mut self, key: i64) {
        match self {
            Self::Small(set) => {
                if !set.insert(key) || set.len() <= EXACT {
                    return;
                }
                let keys = std::mem::take(set);
                *self = Self::Dense {
                    first: key.div_euclid(64),
                    words: VecDeque::new(),
                };
                for k in keys {
                    self.insert(k)
                }
            }
            Self::Dense { first, words } => {
                let word = key.div_euclid(64);
                // Word indices are signed 58-bit values, so their distance fits i64.
                let offset = word - *first;
                let width = if offset < 0 {
                    words.len() as i64 - offset
                } else {
                    offset + 1
                };
                if width > (BYTES / 8) as i64 {
                    let mut bloom = Sbbf::new_with_num_of_bytes(BYTES);
                    for (i, &bits) in words.iter().enumerate() {
                        let base = (*first + i as i64) * 64;
                        let mut bits = bits;
                        while bits != 0 {
                            bloom.insert(&(base + i64::from(bits.trailing_zeros())));
                            bits &= bits - 1;
                        }
                    }
                    bloom.insert(&key);
                    *self = Self::Sparse(bloom);
                    return;
                }
                while *first > word {
                    words.push_front(0);
                    *first -= 1;
                }
                let index = (word - *first) as usize;
                if index >= words.len() {
                    words.resize(index + 1, 0)
                }
                words[index] |= 1 << key.rem_euclid(64);
            }
            Self::Sparse(bloom) => bloom.insert(&key),
            Self::SmallBytes(_) | Self::SparseBytes(_) => {}
        }
    }

    fn contains(&self, key: i64) -> bool {
        match self {
            Self::Small(set) => set.contains(&key),
            Self::Dense { first, words } => usize::try_from(key.div_euclid(64) - first)
                .ok()
                .and_then(|i| words.get(i))
                .is_some_and(|bits| bits & (1 << key.rem_euclid(64)) != 0),
            Self::Sparse(bloom) => bloom.check(&key),
            // A mismatched key type keeps every row: false positives are safe.
            Self::SmallBytes(_) | Self::SparseBytes(_) => true,
        }
    }

    fn insert_bytes(&mut self, key: &[u8]) {
        match self {
            Self::SmallBytes(set) => {
                if set.len() <= EXACT && !set.contains(key) {
                    if set.len() < EXACT {
                        set.insert(key.to_vec());
                        return;
                    }
                    let keys = std::mem::take(set);
                    let mut bloom = Sbbf::new_with_num_of_bytes(BYTES);
                    for k in keys {
                        bloom.insert(k.as_slice())
                    }
                    bloom.insert(key);
                    *self = Self::SparseBytes(bloom);
                }
            }
            Self::SparseBytes(bloom) => bloom.insert(key),
            Self::Small(_) | Self::Dense { .. } | Self::Sparse(_) => {}
        }
    }

    fn contains_bytes(&self, key: &[u8]) -> bool {
        match self {
            Self::SmallBytes(set) => set.contains(key),
            Self::SparseBytes(bloom) => bloom.check(key),
            Self::Small(_) | Self::Dense { .. } | Self::Sparse(_) => true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Int,
    /// Utf8, LargeUtf8 or Utf8View: byte-identical equality only.
    Bytes,
}

#[derive(Debug)]
pub(super) struct Build {
    column: usize,
    kind: Kind,
    pending: Mutex<(Keys, HashSet<usize>)>,
    ready: OnceLock<Keys>,
}

impl Build {
    pub(super) fn new(column: usize, kind: Kind) -> Arc<Self> {
        let keys = match kind {
            Kind::Int => Keys::new(),
            Kind::Bytes => Keys::new_bytes(),
        };
        Arc::new(Self {
            column,
            kind,
            pending: Mutex::new((keys, HashSet::new())),
            ready: OnceLock::new(),
        })
    }

    pub(super) fn probe(self: &Arc<Self>, column: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
        Arc::new(Probe {
            column,
            build: self.clone(),
        })
    }

    pub(super) fn wrap(self: &Arc<Self>, input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        Arc::new(Collect {
            input,
            build: self.clone(),
        })
    }
}

/// Insert every non-null key in `array`; false when the array is not of the build's kind.
fn insert_array(keys: &mut Keys, array: &dyn Array) -> bool {
    if let Some(d) = array.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        let values = d.values().as_ref();
        let mut ok = true;
        for i in d.keys().iter().flatten() {
            let Ok(i) = usize::try_from(i) else {
                continue;
            };
            if i >= values.len() || values.is_null(i) {
                continue;
            }
            ok &= insert_one(keys, values, i);
        }
        return ok;
    }
    if let Some(d) = array.as_any().downcast_ref::<DictionaryArray<Int64Type>>() {
        let values = d.values().as_ref();
        let mut ok = true;
        for i in d.keys().iter().flatten() {
            let Ok(i) = usize::try_from(i) else {
                continue;
            };
            if i >= values.len() || values.is_null(i) {
                continue;
            }
            ok &= insert_one(keys, values, i);
        }
        return ok;
    }
    let mut ok = true;
    for i in 0..array.len() {
        if !array.is_null(i) {
            ok &= insert_one(keys, array, i);
        }
    }
    ok
}

fn insert_one(keys: &mut Keys, array: &dyn Array, i: usize) -> bool {
    if let Some(a) = array.as_any().downcast_ref::<Int32Array>() {
        keys.insert(i64::from(a.value(i)));
        return true;
    }
    if let Some(a) = array.as_any().downcast_ref::<Int64Array>() {
        keys.insert(a.value(i));
        return true;
    }
    if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
        keys.insert_bytes(a.value(i).as_bytes());
        return true;
    }
    if let Some(a) = array.as_any().downcast_ref::<LargeStringArray>() {
        keys.insert_bytes(a.value(i).as_bytes());
        return true;
    }
    if let Some(a) = array.as_any().downcast_ref::<StringViewArray>() {
        keys.insert_bytes(a.value(i).as_bytes());
        return true;
    }
    false
}

fn kind_of(array: &dyn Array) -> Option<Kind> {
    if let Some(d) = array.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        return kind_of(d.values().as_ref());
    }
    if let Some(d) = array.as_any().downcast_ref::<DictionaryArray<Int64Type>>() {
        return kind_of(d.values().as_ref());
    }
    match array.data_type() {
        DataType::Int32 | DataType::Int64 => Some(Kind::Int),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Some(Kind::Bytes),
        _ => None,
    }
}

#[derive(Debug)]
struct Collect {
    input: Arc<dyn ExecutionPlan>,
    build: Arc<Build>,
}

impl DisplayAs for Collect {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ReaderKeysExec")
    }
}

impl ExecutionPlan for Collect {
    fn name(&self) -> &str {
        "ReaderKeysExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self.build.wrap(children[0].clone()))
    }
    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let count = self.properties().output_partitioning().partition_count();
        let mut input = self.input.execute(partition, ctx)?;
        let build = self.build.clone();
        let mut valid = true;
        let stream = futures::stream::poll_fn(move |cx| {
            let item = futures::ready!(input.poll_next_unpin(cx));
            match &item {
                Some(Ok(batch)) => {
                    let array = batch.column(build.column).as_ref();
                    if kind_of(array) == Some(build.kind) {
                        let mut pending = build.pending.lock().unwrap_or_else(|e| e.into_inner());
                        if !insert_array(&mut pending.0, array) {
                            valid = false
                        }
                    } else {
                        valid = false
                    }
                }
                Some(Err(_)) => valid = false,
                None if valid => {
                    let mut pending = build.pending.lock().unwrap_or_else(|e| e.into_inner());
                    if pending.1.insert(partition) && pending.1.len() == count {
                        let _ = build
                            .ready
                            .set(std::mem::replace(&mut pending.0, Keys::new()));
                    }
                }
                None => {}
            }
            std::task::Poll::Ready(item)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

#[derive(Debug)]
struct Probe {
    column: Arc<dyn PhysicalExpr>,
    build: Arc<Build>,
}
impl PartialEq for Probe {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.build, &other.build) && self.column.eq(&other.column)
    }
}
impl Eq for Probe {}
impl Hash for Probe {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.build).hash(state);
        self.column.hash(state)
    }
}
impl fmt::Display for Probe {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "reader_keys({})", self.column)
    }
}
impl PhysicalExpr for Probe {
    fn data_type(&self, _: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }
    fn nullable(&self, _: &Schema) -> Result<bool> {
        Ok(false)
    }
    fn is_volatile_node(&self) -> bool {
        // Not volatile: the row filter evaluates it once per dictionary entry when it reads
        // only one string column. Its column child keeps the const evaluator off it.
        false
    }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.column]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(self.build.probe(children[0].clone()))
    }
    fn fmt_sql(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{self}")
    }
    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let keep = ColumnarValue::Scalar(true.into());
        let Some(keys) = self.build.ready.get() else {
            return Ok(keep);
        };
        let values = self.column.evaluate(batch)?.into_array(batch.num_rows())?;
        // The join decides whether NULL matches. Retain every NULL here.
        let Some(mask) = membership_mask(keys, values.as_ref()) else {
            return Ok(keep);
        };
        Ok(ColumnarValue::Array(Arc::new(mask)))
    }
}

/// One truth value per row: true for NULLs and for keys the build may hold. `None` keeps every
/// row when the array is not of a supported type.
fn membership_mask(keys: &Keys, values: &dyn Array) -> Option<BooleanArray> {
    macro_rules! dictionary {
        ($key:ty) => {
            if let Some(d) = values.as_any().downcast_ref::<DictionaryArray<$key>>() {
                let entries = membership_mask(keys, d.values().as_ref())?;
                let mut out = Vec::with_capacity(d.len());
                for key in d.keys().iter() {
                    let kept = match key.and_then(|k| usize::try_from(k).ok()) {
                        Some(i) if i < entries.len() => entries.value(i),
                        _ => true,
                    };
                    out.push(kept)
                }
                return Some(BooleanArray::from(out));
            }
        };
    }
    dictionary!(Int32Type);
    dictionary!(Int64Type);
    if let Some(a) = values.as_any().downcast_ref::<Int32Array>() {
        return Some(BooleanArray::from_iter((0..a.len()).map(|i| {
            Some(a.is_null(i) || keys.contains(i64::from(a.value(i))))
        })));
    }
    if let Some(a) = values.as_any().downcast_ref::<Int64Array>() {
        return Some(BooleanArray::from_iter(
            (0..a.len()).map(|i| Some(a.is_null(i) || keys.contains(a.value(i)))),
        ));
    }
    if let Some(a) = values.as_any().downcast_ref::<StringArray>() {
        return Some(BooleanArray::from_iter((0..a.len()).map(|i| {
            Some(a.is_null(i) || keys.contains_bytes(a.value(i).as_bytes()))
        })));
    }
    if let Some(a) = values.as_any().downcast_ref::<LargeStringArray>() {
        return Some(BooleanArray::from_iter((0..a.len()).map(|i| {
            Some(a.is_null(i) || keys.contains_bytes(a.value(i).as_bytes()))
        })));
    }
    if let Some(a) = values.as_any().downcast_ref::<StringViewArray>() {
        return Some(BooleanArray::from_iter((0..a.len()).map(|i| {
            Some(a.is_null(i) || keys.contains_bytes(a.value(i).as_bytes()))
        })));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn transitions_preserve_every_key() {
        let mut keys = Keys::new();
        assert!(!keys.contains(0));
        for _ in 0..20000 {
            keys.insert(0)
        }
        assert!(matches!(keys, Keys::Small(_)));
        for i in -6000..6000 {
            keys.insert(i * 2)
        }
        assert!(matches!(keys, Keys::Dense { .. }));
        assert!(!keys.contains(-1));
        for i in -6000..6000 {
            assert!(keys.contains(i * 2))
        }
        for k in [i64::MIN, i64::MAX] {
            keys.insert(k)
        }
        assert!(matches!(keys, Keys::Sparse(_)));
        for k in (-6000..6000).map(|i| i * 2).chain([i64::MIN, i64::MAX]) {
            assert!(keys.contains(k))
        }
    }

    #[test]
    fn dense_range_guards_overflow() {
        let keys = Keys::Dense {
            first: 0,
            words: VecDeque::from([1]),
        };
        assert!(keys.contains(0));
        assert!(!keys.contains(64));
        assert!(!keys.contains(-1));
        assert!(!keys.contains(i64::MIN));
        assert!(!keys.contains(i64::MAX));
        // A first key at each end of i64 must not wrap the range when it widens.
        let mut wide = Keys::new();
        for i in 0..=EXACT {
            wide.insert(i64::MAX - i as i64)
        }
        assert!(matches!(wide, Keys::Dense { .. }));
        wide.insert(i64::MIN);
        assert!(matches!(wide, Keys::Sparse(_)));
        assert!(wide.contains(i64::MIN));
        assert!(wide.contains(i64::MAX));
    }

    #[test]
    fn byte_keys_are_exact_until_sparse() {
        let mut keys = Keys::new_bytes();
        for i in 0..EXACT {
            keys.insert_bytes(format!("k{i}").as_bytes())
        }
        assert!(matches!(keys, Keys::SmallBytes(_)));
        assert!(keys.contains_bytes(b"k0"));
        assert!(!keys.contains_bytes(b"k"));
        keys.insert_bytes(b"k10000");
        assert!(matches!(keys, Keys::SparseBytes(_)));
        for i in 0..=EXACT {
            assert!(keys.contains_bytes(format!("k{i}").as_bytes()))
        }
        assert!(!keys.contains_bytes(b"k2\0"));
    }

    #[test]
    fn probe_keeps_nulls_and_orders_rows() {
        use arrow::array::Float64Array;
        use arrow::datatypes::Field;

        let build = Build::new(0, Kind::Int);
        let mut keys = Keys::new();
        keys.insert(1);
        build.ready.set(keys).ok().expect("empty once lock");
        let probe = build.probe(Arc::new(
            datafusion_physical_expr::expressions::Column::new("k", 0),
        ));

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]))],
        )
        .unwrap();
        let kept = probe.evaluate(&batch).unwrap().into_array(3).unwrap();
        assert_eq!(
            kept.as_any().downcast_ref::<BooleanArray>().unwrap(),
            &BooleanArray::from(vec![true, true, false])
        );

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Float64, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Float64Array::from(vec![Some(f64::NAN), None]))],
        )
        .unwrap();
        let kept = probe.evaluate(&batch).unwrap().into_array(2).unwrap();
        assert_eq!(
            kept.as_any().downcast_ref::<BooleanArray>().unwrap(),
            &BooleanArray::from(vec![true, true])
        );
    }

    #[test]
    fn probe_reads_dictionary_values() {
        use arrow::datatypes::Field;

        let build = Build::new(0, Kind::Bytes);
        let mut keys = Keys::new_bytes();
        keys.insert_bytes(b"a");
        build.ready.set(keys).ok().expect("empty once lock");
        let probe = build.probe(Arc::new(
            datafusion_physical_expr::expressions::Column::new("k", 0),
        ));

        let values = Arc::new(StringArray::from(vec!["a", "b"]));
        let dict = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None, Some(1)]),
            values,
        )
        .unwrap();
        let field = Field::new(
            "k",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        );
        let batch =
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(dict)]).unwrap();
        let kept = probe.evaluate(&batch).unwrap().into_array(3).unwrap();
        assert_eq!(
            kept.as_any().downcast_ref::<BooleanArray>().unwrap(),
            &BooleanArray::from(vec![true, true, false])
        );
    }
}
