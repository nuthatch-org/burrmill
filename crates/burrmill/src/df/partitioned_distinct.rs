//! Partitioned `COUNT(DISTINCT)` for grouped and scalar aggregates.
//!
//! DataFusion's grouped distinct accumulator keeps one `HashSet<(group, value)>` and merges partial
//! states into it, which serialises work when many partitions finish together. Here each `(group,
//! value)` pair is routed to one of sixty-four private sets by the low six bits of its hash; merge
//! and update touch fewer entries per lock or per table, matching the shape burrmill already uses
//! for radix-partitioned `SUM` in [`crate::exec::agg`].

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray, Int64Array, ListArray, ListBuilder,
    PrimitiveArray, PrimitiveBuilder, StringBuilder,
};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Field, FieldRef, Int8Type, Int16Type, Int32Type, Int64Type,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use datafusion_common::hash_utils::RandomState;
use datafusion_common::utils::SingleRowListArrayBuilder;
use datafusion_common::{HashSet, Result, ScalarValue};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, EmitTo, GroupsAccumulator,
    Signature,
};
#[cfg(test)]
use datafusion_functions_aggregate_common::aggregate::count_distinct::PrimitiveDistinctCountGroupsAccumulator;
use hashbrown::HashTable;
use rustc_hash::FxHasher;

const PARTITIONS: usize = 64;
const PARTITION_MASK: usize = PARTITIONS - 1;

/// When set to `0`, the stock DataFusion distinct accumulators are used (for differential tests).
fn partitioned_enabled() -> bool {
    !matches!(
        std::env::var("BURRMILL_PARTITIONED_DISTINCT")
            .ok()
            .as_deref(),
        Some("0")
    )
}

#[inline]
fn partition_of_hash(h: u64) -> usize {
    (h as usize) & PARTITION_MASK
}

#[inline]
fn mix_hash(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[inline]
fn hash_usize_group_value<T: Hash>(group: usize, value: &T) -> u64 {
    let mut h = FxHasher::default();
    group.hash(&mut h);
    value.hash(&mut h);
    mix_hash(h.finish())
}

fn value_type(dt: &DataType) -> DataType {
    match dt {
        DataType::Dictionary(_, v) => value_type(v),
        other => other.clone(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DistinctShape {
    PrimitiveInt,
    Utf8,
    LargeUtf8,
    Binary,
    LargeBinary,
}

fn distinct_shape(dt: &DataType) -> Option<DistinctShape> {
    match value_type(dt) {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Some(DistinctShape::PrimitiveInt),
        DataType::Utf8 => Some(DistinctShape::Utf8),
        DataType::LargeUtf8 => Some(DistinctShape::LargeUtf8),
        DataType::Binary => Some(DistinctShape::Binary),
        DataType::LargeBinary => Some(DistinctShape::LargeBinary),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct PartitionedCount {
    inner: Arc<AggregateUDF>,
}

impl PartitionedCount {
    pub fn udaf(inner: Arc<AggregateUDF>) -> Arc<AggregateUDF> {
        Arc::new(AggregateUDF::from(Self { inner }))
    }
}

impl AggregateUDFImpl for PartitionedCount {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }
    fn is_nullable(&self) -> bool {
        self.inner.is_nullable()
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }
    fn create_sliding_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn Accumulator>> {
        self.inner.create_sliding_accumulator(args)
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if !args.is_distinct || !partitioned_enabled() {
            return self.inner.accumulator(args);
        }
        if args.exprs.len() != 1 {
            return self.inner.accumulator(args);
        }
        let dt = value_type(args.expr_fields[0].data_type());
        let Some(shape) = distinct_shape(&dt) else {
            return self.inner.accumulator(args);
        };
        Ok(match shape {
            DistinctShape::PrimitiveInt => match dt {
                DataType::Int8 => Box::new(ScalarPrimitivePartitioned::<Int8Type>::new()),
                DataType::Int16 => Box::new(ScalarPrimitivePartitioned::<Int16Type>::new()),
                DataType::Int32 => Box::new(ScalarPrimitivePartitioned::<Int32Type>::new()),
                DataType::Int64 => Box::new(ScalarPrimitivePartitioned::<Int64Type>::new()),
                DataType::UInt8 => Box::new(ScalarPrimitivePartitioned::<UInt8Type>::new()),
                DataType::UInt16 => Box::new(ScalarPrimitivePartitioned::<UInt16Type>::new()),
                DataType::UInt32 => Box::new(ScalarPrimitivePartitioned::<UInt32Type>::new()),
                DataType::UInt64 => Box::new(ScalarPrimitivePartitioned::<UInt64Type>::new()),
                _ => return self.inner.accumulator(args),
            },
            DistinctShape::Utf8 => Box::new(ScalarBytesPartitioned::new(BytesKind::Utf8)),
            DistinctShape::LargeUtf8 => Box::new(ScalarBytesPartitioned::new(BytesKind::LargeUtf8)),
            DistinctShape::Binary => Box::new(ScalarBytesPartitioned::new(BytesKind::Binary)),
            DistinctShape::LargeBinary => {
                Box::new(ScalarBytesPartitioned::new(BytesKind::LargeBinary))
            }
        })
    }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        if !args.is_distinct {
            return self.inner.groups_accumulator_supported(args);
        }
        if args.exprs.len() != 1 {
            return false;
        }
        if !partitioned_enabled() {
            return self.inner.groups_accumulator_supported(args);
        }
        distinct_shape(args.expr_fields[0].data_type()).is_some()
    }
    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        if !args.is_distinct || !partitioned_enabled() {
            return self.inner.create_groups_accumulator(args);
        }
        if args.exprs.len() != 1 {
            return self.inner.create_groups_accumulator(args);
        }
        let dt = value_type(args.expr_fields[0].data_type());
        let Some(shape) = distinct_shape(&dt) else {
            return self.inner.create_groups_accumulator(args);
        };
        Ok(match shape {
            DistinctShape::PrimitiveInt => primitive_groups(&dt)?,
            DistinctShape::Utf8 => Box::new(GroupedBytesPartitioned::new(BytesKind::Utf8)),
            DistinctShape::LargeUtf8 => {
                Box::new(GroupedBytesPartitioned::new(BytesKind::LargeUtf8))
            }
            DistinctShape::Binary => Box::new(GroupedBytesPartitioned::new(BytesKind::Binary)),
            DistinctShape::LargeBinary => {
                Box::new(GroupedBytesPartitioned::new(BytesKind::LargeBinary))
            }
        })
    }
    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        self.inner.default_value(data_type)
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

fn primitive_groups(dt: &DataType) -> Result<Box<dyn GroupsAccumulator>> {
    Ok(match dt {
        DataType::Int8 => Box::new(GroupedPrimitivePartitioned::<Int8Type>::new()),
        DataType::Int16 => Box::new(GroupedPrimitivePartitioned::<Int16Type>::new()),
        DataType::Int32 => Box::new(GroupedPrimitivePartitioned::<Int32Type>::new()),
        DataType::Int64 => Box::new(GroupedPrimitivePartitioned::<Int64Type>::new()),
        DataType::UInt8 => Box::new(GroupedPrimitivePartitioned::<UInt8Type>::new()),
        DataType::UInt16 => Box::new(GroupedPrimitivePartitioned::<UInt16Type>::new()),
        DataType::UInt32 => Box::new(GroupedPrimitivePartitioned::<UInt32Type>::new()),
        DataType::UInt64 => Box::new(GroupedPrimitivePartitioned::<UInt64Type>::new()),
        other => {
            return datafusion_common::internal_err!(
                "partitioned count distinct: unexpected primitive type {other}"
            );
        }
    })
}

struct ScalarPrimitivePartitioned<T: ArrowPrimitiveType>
where
    T::Native: Eq + Hash + Copy,
{
    parts: Vec<HashSet<T::Native, RandomState>>,
}

impl<T: ArrowPrimitiveType> std::fmt::Debug for ScalarPrimitivePartitioned<T>
where
    T::Native: Eq + Hash + Copy,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScalarPrimitivePartitioned")
            .field("parts", &self.parts.len())
            .finish()
    }
}

impl<T: ArrowPrimitiveType> ScalarPrimitivePartitioned<T>
where
    T::Native: Eq + Hash + Copy,
{
    fn new() -> Self {
        Self {
            parts: (0..PARTITIONS).map(|_| HashSet::default()).collect(),
        }
    }
    fn note(&mut self, v: T::Native) {
        let p = partition_of_hash(mix_hash({
            let mut h = FxHasher::default();
            v.hash(&mut h);
            h.finish()
        }));
        self.parts[p].insert(v);
    }
}

impl<T: ArrowPrimitiveType + Send> Accumulator for ScalarPrimitivePartitioned<T>
where
    T::Native: Eq + Hash + Copy,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let arr = values[0].as_primitive::<T>();
        for i in 0..arr.len() {
            if arr.is_valid(i) {
                self.note(arr.value(i));
            }
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let lists = states[0].as_list::<i32>();
        for i in 0..lists.len() {
            if lists.is_valid(i) {
                let list = lists.value(i);
                let inner = list.as_primitive::<T>();
                for j in 0..inner.len() {
                    if inner.is_valid(j) {
                        self.note(inner.value(j));
                    }
                }
            }
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut all: Vec<T::Native> = Vec::new();
        for part in &mut self.parts {
            all.extend(part.drain());
        }
        let arr = Arc::new(PrimitiveArray::<T>::from_iter_values(all));
        Ok(vec![
            SingleRowListArrayBuilder::new(arr).build_list_scalar(),
        ])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let n: usize = self.parts.iter().map(|p| p.len()).sum();
        Ok(ScalarValue::Int64(Some(n as i64)))
    }
    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .parts
                .iter()
                .map(|p| {
                    p.capacity() * (std::mem::size_of::<T::Native>() + std::mem::size_of::<u64>())
                })
                .sum::<usize>()
    }
}

#[derive(Debug)]
struct GroupedPrimitivePartitioned<T: ArrowPrimitiveType>
where
    T::Native: Eq + Hash + Copy,
{
    parts: Vec<HashSet<(usize, T::Native), RandomState>>,
    counts: Vec<i64>,
}

impl<T: ArrowPrimitiveType> GroupedPrimitivePartitioned<T>
where
    T::Native: Eq + Hash + Copy,
{
    fn new() -> Self {
        Self {
            parts: (0..PARTITIONS).map(|_| HashSet::default()).collect(),
            counts: Vec::new(),
        }
    }
    fn grow(&mut self, n: usize) {
        if self.counts.len() < n {
            self.counts.resize(n, 0);
        }
    }
    fn note(&mut self, group: usize, value: T::Native) {
        let p = partition_of_hash(hash_usize_group_value(group, &value));
        if self.parts[p].insert((group, value)) {
            self.counts[group] += 1;
        }
    }
    fn insert_without_count(&mut self, group: usize, value: T::Native) {
        let p = partition_of_hash(hash_usize_group_value(group, &value));
        self.parts[p].insert((group, value));
    }
    fn retain_after_first(&mut self, n: usize) {
        let mut retained = Vec::new();
        for part in &mut self.parts {
            for (g, v) in part.drain() {
                if g >= n {
                    retained.push((g - n, v));
                }
            }
        }
        for (g, v) in retained {
            self.insert_without_count(g, v);
        }
    }
    fn drain_emit(&mut self, emit_to: EmitTo) {
        match emit_to {
            EmitTo::All => {
                for part in &mut self.parts {
                    part.clear();
                }
            }
            EmitTo::First(n) => self.retain_after_first(n),
        }
    }
}

impl<T: ArrowPrimitiveType + Send + std::fmt::Debug> GroupsAccumulator
    for GroupedPrimitivePartitioned<T>
where
    T::Native: Eq + Hash + Copy,
{
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.grow(total_num_groups);
        let arr = values[0].as_primitive::<T>();
        for (i, &g) in group_indices.iter().enumerate() {
            let pass = arr.is_valid(i) && opt_filter.is_none_or(|f| f.is_valid(i) && f.value(i));
            if pass {
                self.note(g, arr.value(i));
            }
        }
        Ok(())
    }
    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let counts = emit_to.take_needed(&mut self.counts);
        self.drain_emit(emit_to);
        Ok(Arc::new(Int64Array::from(counts)))
    }
    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let num_emitted = match emit_to {
            EmitTo::All => self.counts.len(),
            EmitTo::First(n) => n,
        };
        let mut offsets = Vec::with_capacity(num_emitted + 1);
        offsets.push(0i32);
        let mut total = 0i32;
        for &c in &self.counts[..num_emitted] {
            total += c as i32;
            offsets.push(total);
        }
        let mut all_values = vec![T::Native::default(); total as usize];
        let mut cursors: Vec<i32> = offsets[..num_emitted].to_vec();

        if matches!(emit_to, EmitTo::All) {
            for part in &mut self.parts {
                for (group_idx, value) in part.drain() {
                    let pos = cursors[group_idx] as usize;
                    all_values[pos] = value;
                    cursors[group_idx] += 1;
                }
            }
            self.counts.clear();
        } else {
            let mut retained = Vec::new();
            for part in &mut self.parts {
                for (group_idx, value) in part.drain() {
                    if group_idx < num_emitted {
                        let pos = cursors[group_idx] as usize;
                        all_values[pos] = value;
                        cursors[group_idx] += 1;
                    } else {
                        retained.push((group_idx - num_emitted, value));
                    }
                }
            }
            for (g, v) in retained {
                self.insert_without_count(g, v);
            }
            let _ = emit_to.take_needed(&mut self.counts);
        }

        let values_array = Arc::new(PrimitiveArray::<T>::new(
            ScalarBuffer::from(all_values),
            None,
        ));
        let list_array = ListArray::new(
            Arc::new(Field::new_list_field(T::DATA_TYPE, true)),
            OffsetBuffer::new(offsets.into()),
            values_array,
            None,
        );
        Ok(vec![Arc::new(list_array)])
    }
    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.grow(total_num_groups);
        let list_array = values[0].as_list::<i32>();
        let inner = list_array.values().as_primitive::<T>();
        let inner_values = inner.values();
        let offsets = list_array.offsets();
        for (row_idx, &group_idx) in group_indices.iter().enumerate() {
            let start = offsets[row_idx] as usize;
            let end = offsets[row_idx + 1] as usize;
            for &value in &inner_values[start..end] {
                self.note(group_idx, value);
            }
        }
        Ok(())
    }
    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let arr = values[0].as_primitive::<T>();
        let values_builder = PrimitiveBuilder::<T>::with_capacity(arr.len());
        let mut builder = ListBuilder::new(values_builder)
            .with_field(Arc::new(Field::new_list_field(T::DATA_TYPE, true)));
        for row in 0..arr.len() {
            let included = arr.is_valid(row)
                && opt_filter.is_none_or(|filter| filter.is_valid(row) && filter.value(row));
            if included {
                builder.values().append_value(arr.value(row));
            }
            builder.append(true);
        }
        Ok(vec![Arc::new(builder.finish())])
    }
    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .parts
                .iter()
                .map(|p| {
                    p.capacity()
                        * (std::mem::size_of::<(usize, T::Native)>() + std::mem::size_of::<u64>())
                })
                .sum::<usize>()
            + self.counts.capacity() * std::mem::size_of::<i64>()
    }
}

#[derive(Clone, Copy, Debug)]
struct BytesEntry {
    hash: u64,
    group: u32,
    off: u32,
    len: u32,
}

#[derive(Debug)]
struct BytesPart {
    arena: Vec<u8>,
    table: HashTable<BytesEntry>,
}

impl Default for BytesPart {
    fn default() -> Self {
        Self {
            arena: Vec::new(),
            table: HashTable::new(),
        }
    }
}

impl BytesPart {
    fn insert(&mut self, hash: u64, group: usize, bytes: &[u8]) -> bool {
        let eq = |e: &BytesEntry| {
            e.hash == hash
                && e.group == group as u32
                && &self.arena[e.off as usize..e.off as usize + e.len as usize] == bytes
        };
        if self.table.find(hash, eq).is_some() {
            return false;
        }
        let off = self.arena.len() as u32;
        let len = bytes.len() as u32;
        self.arena.extend_from_slice(bytes);
        self.table.insert_unique(
            hash,
            BytesEntry {
                hash,
                group: group as u32,
                off,
                len,
            },
            |e| e.hash,
        );
        true
    }
    fn bytes_allocated(&self) -> usize {
        self.arena.capacity() + self.table.capacity() * (std::mem::size_of::<BytesEntry>() + 1)
    }
}

#[derive(Clone, Copy, Debug)]
enum BytesKind {
    Utf8,
    LargeUtf8,
    Binary,
    LargeBinary,
}

fn note_scalar_bytes(parts: &mut [BytesPart], bytes: &[u8]) {
    let h = mix_hash({
        let mut hasher = FxHasher::default();
        hasher.write(bytes);
        hasher.finish()
    });
    let p = partition_of_hash(h);
    parts[p].insert(h, 0, bytes);
}

fn foreach_byte_value(kind: BytesKind, arr: &ArrayRef, mut f: impl FnMut(&[u8])) {
    match kind {
        BytesKind::Utf8 => {
            let a = arr.as_string::<i32>();
            for i in 0..a.len() {
                if a.is_valid(i) {
                    f(a.value(i).as_bytes());
                }
            }
        }
        BytesKind::LargeUtf8 => {
            let a = arr.as_string::<i64>();
            for i in 0..a.len() {
                if a.is_valid(i) {
                    f(a.value(i).as_bytes());
                }
            }
        }
        BytesKind::Binary => {
            let a = arr.as_binary::<i32>();
            for i in 0..a.len() {
                if a.is_valid(i) {
                    f(a.value(i));
                }
            }
        }
        BytesKind::LargeBinary => {
            let a = arr.as_binary::<i64>();
            for i in 0..a.len() {
                if a.is_valid(i) {
                    f(a.value(i));
                }
            }
        }
    }
}

fn bytes_state_array(kind: BytesKind, parts: &mut [BytesPart]) -> ArrayRef {
    match kind {
        BytesKind::Utf8 | BytesKind::LargeUtf8 => {
            let mut values = StringBuilder::new();
            for part in parts {
                for entry in part.table.iter() {
                    let entry = *entry;
                    let b =
                        &part.arena[entry.off as usize..entry.off as usize + entry.len as usize];
                    values.append_value(String::from_utf8_lossy(b));
                }
            }
            Arc::new(values.finish())
        }
        BytesKind::Binary | BytesKind::LargeBinary => {
            let mut values = BinaryBuilder::new();
            for part in parts {
                for entry in part.table.iter() {
                    let entry = *entry;
                    let b =
                        &part.arena[entry.off as usize..entry.off as usize + entry.len as usize];
                    values.append_value(b);
                }
            }
            Arc::new(values.finish())
        }
    }
}

#[derive(Debug)]
struct ScalarBytesPartitioned {
    kind: BytesKind,
    parts: Vec<BytesPart>,
}

impl ScalarBytesPartitioned {
    fn new(kind: BytesKind) -> Self {
        Self {
            kind,
            parts: (0..PARTITIONS).map(|_| BytesPart::default()).collect(),
        }
    }
}

impl Accumulator for ScalarBytesPartitioned {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        foreach_byte_value(self.kind, &values[0], |b| {
            note_scalar_bytes(&mut self.parts, b)
        });
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let lists = states[0].as_list::<i32>();
        for i in 0..lists.len() {
            if lists.is_valid(i) {
                foreach_byte_value(self.kind, &lists.value(i), |b| {
                    note_scalar_bytes(&mut self.parts, b);
                });
            }
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let arr = bytes_state_array(self.kind, &mut self.parts);
        Ok(vec![
            SingleRowListArrayBuilder::new(arr).build_list_scalar(),
        ])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let n: usize = self.parts.iter().map(|p| p.table.len()).sum();
        Ok(ScalarValue::Int64(Some(n as i64)))
    }
    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .parts
                .iter()
                .map(|p| p.bytes_allocated())
                .sum::<usize>()
    }
}

#[derive(Debug)]
struct GroupedBytesPartitioned {
    kind: BytesKind,
    parts: Vec<BytesPart>,
    counts: Vec<i64>,
}

impl GroupedBytesPartitioned {
    fn new(kind: BytesKind) -> Self {
        Self {
            kind,
            parts: (0..PARTITIONS).map(|_| BytesPart::default()).collect(),
            counts: Vec::new(),
        }
    }
    fn grow(&mut self, n: usize) {
        if self.counts.len() < n {
            self.counts.resize(n, 0);
        }
    }
    fn note(&mut self, group: usize, bytes: &[u8]) {
        let h = hash_usize_group_value(group, &bytes);
        let p = partition_of_hash(h);
        if self.parts[p].insert(h, group, bytes) {
            self.counts[group] += 1;
        }
    }
    fn insert_without_count(&mut self, group: usize, bytes: &[u8]) {
        let h = hash_usize_group_value(group, &bytes);
        let p = partition_of_hash(h);
        self.parts[p].insert(h, group, bytes);
    }
    fn retain_after_first(&mut self, n: usize) {
        let mut retained = Vec::new();
        for part in &mut self.parts {
            for entry in part.table.iter() {
                let entry = *entry;
                let g = entry.group as usize;
                let v = part.arena[entry.off as usize..entry.off as usize + entry.len as usize]
                    .to_vec();
                if g >= n {
                    retained.push((g - n, v));
                }
            }
            part.table.clear();
            part.arena.clear();
        }
        for (g, v) in retained {
            self.insert_without_count(g, &v);
        }
    }
    fn take_rows(&mut self, num_emitted: usize, shift: usize) -> Vec<(usize, Vec<u8>)> {
        let mut rows = Vec::new();
        let mut retained = Vec::new();
        for part in &mut self.parts {
            for entry in part.table.iter() {
                let entry = *entry;
                let g = entry.group as usize;
                let v = part.arena[entry.off as usize..entry.off as usize + entry.len as usize]
                    .to_vec();
                if g < num_emitted {
                    rows.push((g, v));
                } else {
                    retained.push((g - shift, v));
                }
            }
            part.table.clear();
            part.arena.clear();
        }
        for (g, v) in retained {
            self.insert_without_count(g, &v);
        }
        rows
    }
}

impl GroupsAccumulator for GroupedBytesPartitioned {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.grow(total_num_groups);
        match self.kind {
            BytesKind::Utf8 => {
                let arr = values[0].as_string::<i32>();
                for (i, &g) in group_indices.iter().enumerate() {
                    if arr.is_valid(i) && opt_filter.is_none_or(|f| f.is_valid(i) && f.value(i)) {
                        self.note(g, arr.value(i).as_bytes());
                    }
                }
            }
            BytesKind::LargeUtf8 => {
                let arr = values[0].as_string::<i64>();
                for (i, &g) in group_indices.iter().enumerate() {
                    if arr.is_valid(i) && opt_filter.is_none_or(|f| f.is_valid(i) && f.value(i)) {
                        self.note(g, arr.value(i).as_bytes());
                    }
                }
            }
            BytesKind::Binary => {
                let arr = values[0].as_binary::<i32>();
                for (i, &g) in group_indices.iter().enumerate() {
                    if arr.is_valid(i) && opt_filter.is_none_or(|f| f.is_valid(i) && f.value(i)) {
                        self.note(g, arr.value(i));
                    }
                }
            }
            BytesKind::LargeBinary => {
                let arr = values[0].as_binary::<i64>();
                for (i, &g) in group_indices.iter().enumerate() {
                    if arr.is_valid(i) && opt_filter.is_none_or(|f| f.is_valid(i) && f.value(i)) {
                        self.note(g, arr.value(i));
                    }
                }
            }
        }
        Ok(())
    }
    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let counts = emit_to.take_needed(&mut self.counts);
        match emit_to {
            EmitTo::All => {
                for part in &mut self.parts {
                    part.table.clear();
                    part.arena.clear();
                }
            }
            EmitTo::First(n) => self.retain_after_first(n),
        }
        Ok(Arc::new(Int64Array::from(counts)))
    }
    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let num_emitted = match emit_to {
            EmitTo::All => self.counts.len(),
            EmitTo::First(n) => n,
        };
        let shift = match emit_to {
            EmitTo::All => 0,
            EmitTo::First(n) => n,
        };
        let rows = self.take_rows(num_emitted, shift);
        let mut per_group: Vec<Vec<Vec<u8>>> = (0..num_emitted).map(|_| Vec::new()).collect();
        for (g, v) in rows {
            per_group[g].push(v);
        }
        let elem = match self.kind {
            BytesKind::Utf8 => DataType::Utf8,
            BytesKind::LargeUtf8 => DataType::LargeUtf8,
            BytesKind::Binary => DataType::Binary,
            BytesKind::LargeBinary => DataType::LargeBinary,
        };
        let list = match self.kind {
            BytesKind::Utf8 | BytesKind::LargeUtf8 => {
                let mut builder = ListBuilder::new(StringBuilder::new())
                    .with_field(Arc::new(Field::new_list_field(elem, true)));
                for values in &per_group {
                    for v in values {
                        builder.values().append_value(String::from_utf8_lossy(v));
                    }
                    builder.append(true);
                }
                builder.finish()
            }
            BytesKind::Binary | BytesKind::LargeBinary => {
                let mut builder = ListBuilder::new(BinaryBuilder::new())
                    .with_field(Arc::new(Field::new_list_field(elem, true)));
                for values in &per_group {
                    for v in values {
                        builder.values().append_value(v);
                    }
                    builder.append(true);
                }
                builder.finish()
            }
        };
        if matches!(emit_to, EmitTo::All) {
            self.counts.clear();
        } else {
            let _ = emit_to.take_needed(&mut self.counts);
        }
        Ok(vec![Arc::new(list)])
    }
    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.grow(total_num_groups);
        let list_array = values[0].as_list::<i32>();
        let inner = list_array.values();
        let offsets = list_array.offsets();
        for (row_idx, &group_idx) in group_indices.iter().enumerate() {
            let start = offsets[row_idx] as usize;
            let end = offsets[row_idx + 1] as usize;
            match self.kind {
                BytesKind::Utf8 => {
                    let arr = inner.as_string::<i32>();
                    for i in start..end {
                        self.note(group_idx, arr.value(i).as_bytes());
                    }
                }
                BytesKind::LargeUtf8 => {
                    let arr = inner.as_string::<i64>();
                    for i in start..end {
                        self.note(group_idx, arr.value(i).as_bytes());
                    }
                }
                BytesKind::Binary => {
                    let arr = inner.as_binary::<i32>();
                    for i in start..end {
                        self.note(group_idx, arr.value(i));
                    }
                }
                BytesKind::LargeBinary => {
                    let arr = inner.as_binary::<i64>();
                    for i in start..end {
                        self.note(group_idx, arr.value(i));
                    }
                }
            }
        }
        Ok(())
    }
    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let data_type = values[0].data_type().clone();
        let list = match self.kind {
            BytesKind::Utf8 => {
                let arr = values[0].as_string::<i32>();
                let mut builder = ListBuilder::new(StringBuilder::new())
                    .with_field(Arc::new(Field::new_list_field(data_type, true)));
                for row in 0..arr.len() {
                    let included = arr.is_valid(row)
                        && opt_filter.is_none_or(|f| f.is_valid(row) && f.value(row));
                    if included {
                        builder.values().append_value(arr.value(row));
                    }
                    builder.append(true);
                }
                builder.finish()
            }
            BytesKind::LargeUtf8 => {
                let arr = values[0].as_string::<i64>();
                let mut builder = ListBuilder::new(StringBuilder::new())
                    .with_field(Arc::new(Field::new_list_field(data_type, true)));
                for row in 0..arr.len() {
                    let included = arr.is_valid(row)
                        && opt_filter.is_none_or(|f| f.is_valid(row) && f.value(row));
                    if included {
                        builder.values().append_value(arr.value(row));
                    }
                    builder.append(true);
                }
                builder.finish()
            }
            BytesKind::Binary => {
                let arr = values[0].as_binary::<i32>();
                let mut builder = ListBuilder::new(BinaryBuilder::new())
                    .with_field(Arc::new(Field::new_list_field(data_type, true)));
                for row in 0..arr.len() {
                    let included = arr.is_valid(row)
                        && opt_filter.is_none_or(|f| f.is_valid(row) && f.value(row));
                    if included {
                        builder.values().append_value(arr.value(row));
                    }
                    builder.append(true);
                }
                builder.finish()
            }
            BytesKind::LargeBinary => {
                let arr = values[0].as_binary::<i64>();
                let mut builder = ListBuilder::new(BinaryBuilder::new())
                    .with_field(Arc::new(Field::new_list_field(data_type, true)));
                for row in 0..arr.len() {
                    let included = arr.is_valid(row)
                        && opt_filter.is_none_or(|f| f.is_valid(row) && f.value(row));
                    if included {
                        builder.values().append_value(arr.value(row));
                    }
                    builder.append(true);
                }
                builder.finish()
            }
        };
        Ok(vec![Arc::new(list)])
    }
    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .parts
                .iter()
                .map(|p| p.bytes_allocated())
                .sum::<usize>()
            + self.counts.capacity() * std::mem::size_of::<i64>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;
    use arrow::datatypes::Int32Type;

    fn i64_values(a: &ArrayRef) -> Vec<i64> {
        a.as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    fn assert_i64_eq(got: &ArrayRef, expect: &[i64]) {
        assert_eq!(i64_values(got), expect);
    }

    #[test]
    fn primitive_grouped_emit_first_matches_stock() -> Result<()> {
        let values = Arc::new(arrow::array::Int32Array::from(vec![
            1, 2, 3, 1, 1, 2, 1, 2, 3,
        ])) as ArrayRef;
        let group_indices = vec![0usize, 0, 0, 1, 2, 2, 3, 3, 3];

        let mut part = GroupedPrimitivePartitioned::<Int32Type>::new();
        let mut stock = PrimitiveDistinctCountGroupsAccumulator::<Int32Type>::new();
        part.update_batch(std::slice::from_ref(&values), &group_indices, None, 4)?;
        stock.update_batch(std::slice::from_ref(&values), &group_indices, None, 4)?;

        let first_part = part.evaluate(EmitTo::First(2))?;
        let first_stock = stock.evaluate(EmitTo::First(2))?;
        assert_i64_eq(&first_part, &i64_values(&first_stock));

        let tail_values = Arc::new(arrow::array::Int32Array::from(vec![3, 2, 7])) as ArrayRef;
        let tail_groups = vec![0usize, 1, 1];
        part.update_batch(std::slice::from_ref(&tail_values), &tail_groups, None, 2)?;
        stock.update_batch(std::slice::from_ref(&tail_values), &tail_groups, None, 2)?;

        let rest_part = part.evaluate(EmitTo::All)?;
        let rest_stock = stock.evaluate(EmitTo::All)?;
        assert_i64_eq(&rest_part, &i64_values(&rest_stock));

        part.update_batch(std::slice::from_ref(&values), &group_indices, None, 4)?;
        stock.update_batch(std::slice::from_ref(&values), &group_indices, None, 4)?;
        let state_part = part.state(EmitTo::First(2))?;
        let state_stock = stock.state(EmitTo::First(2))?;
        assert_eq!(state_part[0].len(), state_stock[0].len());

        part.merge_batch(&state_stock, &[0, 1], 2)?;
        stock.merge_batch(&state_stock, &[0, 1], 2)?;
        assert_i64_eq(
            &part.evaluate(EmitTo::All)?,
            &i64_values(&stock.evaluate(EmitTo::All)?),
        );
        Ok(())
    }

    #[test]
    fn bytes_grouped_emit_first_matches_stock_via_int_strings() -> Result<()> {
        let values = Arc::new(StringArray::from(vec![
            "1", "2", "3", "1", "1", "2", "1", "2", "3",
        ])) as ArrayRef;
        let group_indices = vec![0usize, 0, 0, 1, 2, 2, 3, 3, 3];

        let mut bytes = GroupedBytesPartitioned::new(BytesKind::Utf8);
        let mut stock = PrimitiveDistinctCountGroupsAccumulator::<Int32Type>::new();
        let int_values = Arc::new(arrow::array::Int32Array::from(vec![
            1, 2, 3, 1, 1, 2, 1, 2, 3,
        ])) as ArrayRef;

        bytes.update_batch(std::slice::from_ref(&values), &group_indices, None, 4)?;
        stock.update_batch(std::slice::from_ref(&int_values), &group_indices, None, 4)?;

        assert_i64_eq(
            &bytes.evaluate(EmitTo::First(2))?,
            &i64_values(&stock.evaluate(EmitTo::First(2))?),
        );

        let tail_str = Arc::new(StringArray::from(vec!["3", "2", "7"])) as ArrayRef;
        let tail_int = Arc::new(arrow::array::Int32Array::from(vec![3, 2, 7])) as ArrayRef;
        let tail_groups = vec![0usize, 1, 1];
        bytes.update_batch(std::slice::from_ref(&tail_str), &tail_groups, None, 2)?;
        stock.update_batch(std::slice::from_ref(&tail_int), &tail_groups, None, 2)?;
        assert_i64_eq(
            &bytes.evaluate(EmitTo::All)?,
            &i64_values(&stock.evaluate(EmitTo::All)?),
        );

        let mut bytes_merge = GroupedBytesPartitioned::new(BytesKind::Utf8);
        let mut stock_merge = PrimitiveDistinctCountGroupsAccumulator::<Int32Type>::new();
        bytes_merge.update_batch(std::slice::from_ref(&values), &group_indices, None, 4)?;
        stock_merge.update_batch(std::slice::from_ref(&int_values), &group_indices, None, 4)?;
        let state_bytes = bytes_merge.state(EmitTo::First(2))?;
        let state_stock = stock_merge.state(EmitTo::First(2))?;

        let mut bytes_tail = GroupedBytesPartitioned::new(BytesKind::Utf8);
        let mut stock_tail = PrimitiveDistinctCountGroupsAccumulator::<Int32Type>::new();
        bytes_tail.merge_batch(&state_bytes, &[0, 1], 2)?;
        stock_tail.merge_batch(&state_stock, &[0, 1], 2)?;
        assert_i64_eq(
            &bytes_tail.evaluate(EmitTo::All)?,
            &i64_values(&stock_tail.evaluate(EmitTo::All)?),
        );
        Ok(())
    }

    #[test]
    fn primitive_grouped_matches_stock_accumulator() -> Result<()> {
        let values = Arc::new(arrow::array::Int32Array::from(vec![
            Some(1),
            Some(2),
            Some(2),
            None,
            Some(3),
            Some(4),
            Some(5),
            Some(5),
        ])) as ArrayRef;
        let filter = BooleanArray::from(vec![
            Some(true),
            Some(true),
            Some(true),
            Some(true),
            None,
            Some(true),
            Some(true),
            Some(true),
        ]);
        let group_indices = vec![0usize, 1, 0, 1, 0, 0, 0, 0];

        let mut part = GroupedPrimitivePartitioned::<Int32Type>::new();
        part.update_batch(
            std::slice::from_ref(&values),
            &group_indices,
            Some(&filter),
            2,
        )?;
        let got = part.evaluate(EmitTo::All)?;

        let mut stock = PrimitiveDistinctCountGroupsAccumulator::<Int32Type>::new();
        stock.update_batch(
            std::slice::from_ref(&values),
            &group_indices,
            Some(&filter),
            2,
        )?;
        let expect = stock.evaluate(EmitTo::All)?;

        assert_eq!(
            got.as_ref().as_any().downcast_ref::<Int64Array>().unwrap(),
            expect
                .as_ref()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
        );
        Ok(())
    }

    #[test]
    fn pairs_spread_across_partitions() {
        let mut counts = [0usize; PARTITIONS];
        for g in 0..100usize {
            for v in 0..1000i32 {
                let p = partition_of_hash(hash_usize_group_value(g, &v));
                counts[p] += 1;
            }
        }
        let expected = 100 * 1000 / PARTITIONS;
        let worst = counts.iter().map(|c| c.abs_diff(expected)).max().unwrap();
        assert!(
            worst < expected / 2,
            "lopsided partition spread: {counts:?}"
        );
    }
}
