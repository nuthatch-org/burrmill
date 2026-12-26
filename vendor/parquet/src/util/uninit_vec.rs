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

//! Helpers for growing [`Vec`] decode buffers without zero-initialization when sound.

use crate::errors::Result;

/// Grows `vec` by `additional` **Copy** elements without initializing them.
///
/// # Safety
///
/// Callers must fully initialize `vec[old_len..old_len+additional]` before any safe
/// read, and must truncate or commit before any element with `Drop` could run.
pub(crate) unsafe fn extend_uninit_copy<T: Copy>(vec: &mut Vec<T>, additional: usize) {
    let old_len = vec.len();
    let new_len = old_len
        .checked_add(additional)
        .expect("vec length overflow");
    vec.reserve(additional);
    // SAFETY: capacity was reserved; caller initializes Copy slots before reads.
    unsafe {
        vec.set_len(new_len);
    }
}

/// Decode up to `num_slots` values into the tail of `vec` without zero-filling (Copy types only).
pub(crate) fn decode_into_copy<T: Copy>(
    vec: &mut Vec<T>,
    num_slots: usize,
    decode: impl FnOnce(&mut [T]) -> Result<usize>,
) -> Result<usize> {
    let start = vec.len();
    // SAFETY: `decode` initializes every element it returns; we truncate to `start + read`.
    unsafe {
        extend_uninit_copy(vec, num_slots);
    }
    match decode(&mut vec[start..]) {
        Ok(read) => {
            vec.truncate(start + read);
            Ok(read)
        }
        Err(e) => {
            vec.truncate(start);
            Err(e)
        }
    }
}

/// Decode into the tail of `vec`, default-initializing slots first (for types with `Drop`).
pub(crate) fn decode_into_default<T: Default + Clone>(
    vec: &mut Vec<T>,
    num_slots: usize,
    decode: impl FnOnce(&mut [T]) -> Result<usize>,
) -> Result<usize> {
    let start = vec.len();
    vec.resize(start + num_slots, T::default());
    match decode(&mut vec[start..]) {
        Ok(read) => {
            vec.truncate(start + read);
            Ok(read)
        }
        Err(e) => {
            vec.truncate(start);
            Err(e)
        }
    }
}

/// Grows a value buffer for decoding, using uninitialized spare capacity only when sound.
pub trait DecodeIntoVec: Sized {
    fn decode_into_vec(
        vec: &mut Vec<Self>,
        num_slots: usize,
        decode: impl FnOnce(&mut [Self]) -> Result<usize>,
    ) -> Result<usize>;
}

macro_rules! impl_decode_uninit_copy {
    ($($t:ty),* $(,)?) => {
        $(
            impl DecodeIntoVec for $t {
                fn decode_into_vec(
                    vec: &mut Vec<Self>,
                    num_slots: usize,
                    decode: impl FnOnce(&mut [Self]) -> Result<usize>,
                ) -> Result<usize> {
                    decode_into_copy(vec, num_slots, decode)
                }
            }
        )*
    };
}

impl_decode_uninit_copy!(bool, i32, i64, f32, f64, crate::data_type::Int96);

impl DecodeIntoVec for crate::data_type::ByteArray {
    fn decode_into_vec(
        vec: &mut Vec<Self>,
        num_slots: usize,
        decode: impl FnOnce(&mut [Self]) -> Result<usize>,
    ) -> Result<usize> {
        decode_into_default(vec, num_slots, decode)
    }
}

impl DecodeIntoVec for crate::data_type::FixedLenByteArray {
    fn decode_into_vec(
        vec: &mut Vec<Self>,
        num_slots: usize,
        decode: impl FnOnce(&mut [Self]) -> Result<usize>,
    ) -> Result<usize> {
        decode_into_default(vec, num_slots, decode)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::ParquetError;

    #[test]
    fn decode_into_copy_truncates_on_error() {
        let mut v: Vec<i32> = vec![1, 2];
        let err = decode_into_copy(&mut v, 4, |_| {
            Err(ParquetError::General("fail".into()))
        })
        .unwrap_err();
        assert!(err.to_string().contains("fail"));
        assert_eq!(v, vec![1, 2]);
    }

    #[test]
    fn decode_into_default_truncates_on_error() {
        use crate::data_type::ByteArray;

        let mut v = vec![ByteArray::default()];
        let err = decode_into_default(&mut v, 2, |_| {
            Err(ParquetError::General("fail".into()))
        })
        .unwrap_err();
        assert!(err.to_string().contains("fail"));
        assert_eq!(v.len(), 1);
    }
}