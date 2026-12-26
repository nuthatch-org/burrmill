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

use arrow_buffer::bit_util::get_bit;

use crate::arrow::buffer::bit_util::iter_set_bits_rev;
use crate::errors::Result;

fn valid_mask_len_bits(valid_mask: &[u8]) -> usize {
    valid_mask.len().saturating_mul(8)
}

fn level_valid_bit(valid_mask: &[u8], index: usize, end: usize) -> Result<bool> {
    if index >= end {
        return Err(general_err!(
            "corrupt level data: valid_mask index {} is out of range (end={})",
            index,
            end
        ));
    }
    if index >= valid_mask_len_bits(valid_mask) {
        return Err(general_err!(
            "corrupt level data: valid_mask too short for {} level slots (have {} bits)",
            end,
            valid_mask_len_bits(valid_mask)
        ));
    }
    Ok(get_bit(valid_mask, index))
}

/// A buffer that supports padding with nulls
pub trait ValuesBuffer {
    /// Create a new buffer with capacity for at least `capacity` logical values
    fn with_capacity(capacity: usize) -> Self;

    /// Reserve capacity for `additional` more logical values.
    ///
    /// Callers should use this once the level decoders have determined how
    /// many output slots are actually needed for the next read.
    fn reserve_exact(&mut self, additional: usize);

    /// If a column contains nulls, more level data may be read than value data, as null
    /// values are not encoded. Therefore, first the levels data is read, the null count
    /// determined, and then the corresponding number of values read to a [`ValuesBuffer`].
    ///
    /// It is then necessary to move this values data into positions that correspond to
    /// the non-null level positions. This is what this method does.
    ///
    /// It is provided with:
    ///
    /// - `read_offset` - the offset in [`ValuesBuffer`] to start null padding from
    /// - `values_read` - the number of values read
    /// - `levels_read` - the number of levels read
    /// - `valid_mask` - a packed mask of valid levels
    ///
    /// Returns an error if the inputs are inconsistent, for example because the
    /// decoded data was corrupt. This must not panic on such input.
    fn pad_nulls(
        &mut self,
        read_offset: usize,
        values_read: usize,
        levels_read: usize,
        valid_mask: &[u8],
    ) -> Result<()>;
}

impl<T: Copy + Default> ValuesBuffer for Vec<T> {
    fn with_capacity(capacity: usize) -> Self {
        Vec::with_capacity(capacity)
    }

    fn reserve_exact(&mut self, additional: usize) {
        Vec::reserve_exact(self, additional)
    }

    fn pad_nulls(
        &mut self,
        read_offset: usize,
        values_read: usize,
        levels_read: usize,
        valid_mask: &[u8],
    ) -> Result<()> {
        let end = read_offset + levels_read;
        if end > valid_mask_len_bits(valid_mask) {
            return Err(general_err!(
                "corrupt level data: valid_mask too short for {} level slots (have {} bits)",
                end,
                valid_mask_len_bits(valid_mask)
            ));
        }
        if self.len() < read_offset + values_read {
            return Err(general_err!(
                "corrupt level data: value buffer shorter than values_read"
            ));
        }

        self.reserve(end.saturating_sub(self.len()));
        self.resize(end, T::default());

        let values_range = read_offset..read_offset + values_read;
        for (value_pos, level_pos) in values_range.rev().zip(iter_set_bits_rev(valid_mask)) {
            if level_pos >= end {
                return Err(general_err!(
                    "corrupt level data: level index {} is out of range (end={})",
                    level_pos,
                    end
                ));
            }
            debug_assert!(level_pos >= value_pos);
            if level_pos <= value_pos {
                break;
            }
            self[level_pos] = self[value_pos];
        }

        for i in read_offset..end {
            if !level_valid_bit(valid_mask, i, end)? {
                self[i] = T::default();
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_buffer::Buffer;

    #[test]
    fn pad_nulls_short_mask_returns_err() {
        let mut values: Vec<i32> = vec![10, 20];
        let mask: &[u8] = &[];
        let err = values.pad_nulls(0, 2, 4, mask).unwrap_err();
        assert!(
            err.to_string().contains("valid_mask too short"),
            "unexpected: {err}"
        );
    }

    #[test]
    fn pad_nulls_leaves_null_defaults() {
        let mut values: Vec<i32> = vec![7];
        let mask = Buffer::from_iter([true, false, true]);
        values.pad_nulls(0, 1, 3, mask.as_slice()).unwrap();
        assert_eq!(values, vec![7, 0, 7]);
    }
}