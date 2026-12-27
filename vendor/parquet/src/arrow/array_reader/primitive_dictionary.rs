// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::arrow::array_reader::{ArrayReader, read_records, skip_records};
use crate::arrow::record_reader::{GenericRecordReader, buffer::ValuesBuffer};
use crate::basic::Encoding;
use crate::column::page::PageIterator;
use crate::column::reader::decoder::{ColumnValueDecoder, ColumnValueDecoderImpl};
use crate::data_type::DataType;
use crate::encodings::rle::RleDecoder;
use crate::errors::Result;
use crate::schema::types::ColumnDescPtr;
use arrow_array::{ArrayRef, DictionaryArray, Int32Array, PrimitiveArray, types::{ArrowPrimitiveType, Int32Type}};
use arrow_buffer::NullBuffer;
use arrow_schema::DataType as ArrowType;
use bytes::Bytes;
use std::{any::Any, sync::Arc};

struct Batch<V> {
    keys: Vec<i32>,
    values: Arc<Vec<V>>,
}

impl<V> ValuesBuffer for Batch<V> {
    fn with_capacity(capacity: usize) -> Self {
        Self { keys: Vec::with_capacity(capacity), values: Arc::default() }
    }

    fn reserve_exact(&mut self, additional: usize) {
        self.keys.reserve_exact(additional);
    }

    fn pad_nulls(&mut self, offset: usize, values: usize, levels: usize, mask: &[u8]) -> Result<()> {
        self.keys.pad_nulls(offset, values, levels, mask)
    }
}

struct Decoder<T: DataType> {
    plain: ColumnValueDecoderImpl<T>,
    dict: Option<Arc<Vec<T::T>>>,
    indices: Option<(RleDecoder, usize)>,
}

impl<T: DataType> ColumnValueDecoder for Decoder<T> where T::T: Copy {
    type Buffer = Batch<T::T>;

    fn new(col: &ColumnDescPtr) -> Self {
        Self { plain: ColumnValueDecoderImpl::new(col), dict: None, indices: None }
    }

    fn set_dict(&mut self, data: Bytes, count: u32, encoding: Encoding, _: bool) -> Result<()> {
        if self.dict.is_some() {
            return Err(general_err!("Column cannot have more than one dictionary"));
        }
        if !matches!(encoding, Encoding::PLAIN | Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY) {
            return Err(nyi_err!("Invalid/Unsupported encoding type for dictionary: {}", encoding));
        }
        let count = count as usize;
        if count > data.len() / size_of::<T::T>() || count > i32::MAX as usize {
            return Err(general_err!("Invalid primitive dictionary length"));
        }
        self.plain.set_data(Encoding::PLAIN, data, count, Some(count))?;
        let mut values = Vec::new();
        if self.plain.read(&mut values, count)? != count {
            return Err(general_err!("Truncated primitive dictionary"));
        }
        self.dict = Some(Arc::new(values));
        Ok(())
    }

    fn set_data(&mut self, encoding: Encoding, data: Bytes, levels: usize, count: Option<usize>) -> Result<()> {
        self.indices = None;
        if matches!(encoding, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY) {
            let width = data.first().copied().filter(|w| *w <= 32)
                .ok_or_else(|| general_err!("Invalid dictionary bit width"))?;
            let mut decoder = RleDecoder::new(width);
            decoder.set_data(data.slice(1..))?;
            self.indices = Some((decoder, count.unwrap_or(levels)));
            Ok(())
        } else {
            self.plain.set_data(encoding, data, levels, count)
        }
    }

    fn read(&mut self, out: &mut Self::Buffer, count: usize) -> Result<usize> {
        if let Some((decoder, remaining)) = &mut self.indices {
            let dict = self.dict.as_ref().ok_or_else(|| general_err!("Missing dictionary"))?;
            let start = out.keys.len();
            out.keys.resize(start + count.min(*remaining), 0);
            let n = decoder.get_batch(&mut out.keys[start..])?;
            out.keys.truncate(start + n);
            *remaining -= n;
            if out.values.is_empty() {
                out.values = Arc::clone(dict);
            }
            // A batch can cross column chunks. Remap only the new chunk's keys.
            if !Arc::ptr_eq(dict, &out.values) {
                let values = Arc::make_mut(&mut out.values);
                for key in &mut out.keys[start..] {
                    let value = dict.get(*key as usize).ok_or_else(|| general_err!("Invalid dictionary index"))?;
                    *key = i32::try_from(values.len()).map_err(|_| general_err!("Dictionary overflow"))?;
                    values.push(*value);
                }
            }
            Ok(n)
        } else {
            // PLAIN fallback: give each new value its own key without hashing.
            let values = Arc::make_mut(&mut out.values);
            let start = values.len();
            let n = self.plain.read(values, count)?;
            let end = i32::try_from(values.len()).map_err(|_| general_err!("Dictionary overflow"))?;
            out.keys.extend(start as i32..end);
            Ok(n)
        }
    }

    fn skip_values(&mut self, count: usize) -> Result<usize> {
        if let Some((decoder, remaining)) = &mut self.indices {
            let n = decoder.skip(count.min(*remaining))?;
            *remaining -= n;
            Ok(n)
        } else {
            self.plain.skip_values(count)
        }
    }
}

struct Reader<T: DataType> {
    pages: Box<dyn PageIterator>,
    records: GenericRecordReader<Batch<T::T>, Decoder<T>>,
    target: ArrowType,
    def: Option<Vec<i16>>,
    physical: fn(Vec<T::T>) -> ArrayRef,
}

pub(super) fn make<T, A>(pages: Box<dyn PageIterator>, col: ColumnDescPtr, target: ArrowType, size: usize) -> Box<dyn ArrayReader>
where T: DataType<T = A::Native>, A: ArrowPrimitiveType {
    Box::new(Reader::<T> {
        pages, records: GenericRecordReader::new(col, size), target, def: None,
        physical: |v| Arc::new(PrimitiveArray::<A>::new(v.into(), None)),
    })
}

impl<T: DataType> ArrayReader for Reader<T> where T::T: Copy + Sync {
    fn as_any(&self) -> &dyn Any { self }
    fn get_data_type(&self) -> &ArrowType { &self.target }
    fn read_records(&mut self, n: usize) -> Result<usize> {
        read_records(&mut self.records, self.pages.as_mut(), n)
    }
    fn skip_records(&mut self, n: usize) -> Result<usize> {
        skip_records(&mut self.records, self.pages.as_mut(), n)
    }
    fn get_def_levels(&self) -> Option<&[i16]> { self.def.as_deref() }
    fn get_rep_levels(&self) -> Option<&[i16]> { None }
    fn max_def_level(&self) -> i16 { self.records.max_def_level() }

    fn consume_batch(&mut self) -> Result<ArrayRef> {
        self.def = self.records.consume_def_levels();
        let batch = self.records.consume_record_data();
        let nulls = self.records.consume_compact_bitmap()
            .and_then(|b| NullBuffer::from_unsliced_buffer(b, batch.keys.len()));
        self.records.reset();
        let ArrowType::Dictionary(_, value) = &self.target else {
            return Err(general_err!("Expected dictionary type"));
        };
        let physical = (self.physical)(Arc::unwrap_or_clone(batch.values));
        let values = super::primitive_array::coerce_array(physical, value)?;
        let keys = Int32Array::new(batch.keys.into(), nulls);
        Ok(Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values)?))
    }
}
