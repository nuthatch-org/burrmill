//! Optional whole-chunk aggregation for small, plain signed integer dictionaries.
//! A rejected chunk must be read again with the ordinary reader. No partial
//! counts escape, including when a writer switches to PLAIN halfway through.

use std::collections::BTreeMap;

use super::page::Page;
use crate::basic::{ConvertedType, Encoding, Type};
use crate::file::reader::RowGroupReader;

/// Results for a single column after applying a value-only predicate.
#[derive(Debug, Default, PartialEq)]
pub struct IntegerRuns {
    /// Grouped COUNT(*), keyed by physical value across dictionaries.
    pub groups: BTreeMap<i64, u64>,
    /// Filtered COUNT(*).
    pub count: u64,
    /// Exact widened sum. The caller still applies SQL result-type bounds.
    pub sum: Option<i128>,
    /// Data pages processed without materializing validity or values.
    pub pages: u64,
    /// Number of repeated runs, excluding packed groups.
    pub repeated: u64,
}

impl IntegerRuns {
    /// Filtered minimum and maximum, both absent on empty input.
    pub fn extrema(&self) -> Option<(i64, i64)> {
        Some((*self.groups.keys().next()?, *self.groups.keys().next_back()?))
    }
}

/// Try a complete row group with no row selection. Pass only a deterministic
/// predicate on this column. On None, reopen the chunk normally for decoding
/// and error reporting. Never combine local ids between row groups.
pub fn aggregate(
    group: &dyn RowGroupReader,
    column: usize,
    accepts: impl Fn(i64) -> bool,
) -> Option<IntegerRuns> {
    if column >= group.num_columns() {
        return None;
    }
    let meta = group.metadata().column(column);
    let desc = meta.column_descr();
    if desc.max_rep_level() != 0 || !matches!(desc.max_def_level(), 0 | 1)
        || desc.logical_type_ref().is_some() || desc.converted_type() != ConvertedType::NONE
        || meta.num_values() != group.metadata().num_rows()
    {
        return None;
    }
    let size = match desc.physical_type() {
        Type::INT32 => 4,
        Type::INT64 => 8,
        _ => return None,
    };
    let mut pages = group.get_column_page_reader(column).ok()?;
    let Page::DictionaryPage { buf, num_values, encoding: Encoding::PLAIN, .. } =
        pages.get_next_page().ok()?? else { return None };
    if num_values > 4096 || buf.len() != num_values as usize * size {
        return None;
    }
    let mut bins = Vec::with_capacity(num_values as usize);
    for bytes in buf.chunks_exact(size) {
        let value = if size == 4 {
            i64::from(i32::from_le_bytes(bytes.try_into().ok()?))
        } else {
            i64::from_le_bytes(bytes.try_into().ok()?)
        };
        bins.push((value, accepts(value), 0u64));
    }
    let mut out = IntegerRuns::default();
    let mut remaining = u64::try_from(meta.num_values()).ok()?;
    while let Some(page) = pages.get_next_page().ok()? {
        let rows = page.num_values();
        remaining = remaining.checked_sub(u64::from(rows))?;
        let ids = present_ids(&page, desc.max_def_level() == 1)?;
        let (&width, data) = ids.split_first()?;
        walk(data, width, rows, |id, n, repeated| {
            let (_, keep, count) = bins.get_mut(id)?;
            if *keep {
                *count += u64::from(n);
            }
            out.repeated += u64::from(repeated);
            Some(())
        })?;
        out.pages += 1;
    }
    if remaining != 0 {
        return None;
    }
    // At most i64::MAX rows of i64, so even the sum of magnitudes fits i128.
    for (value, _, count) in bins {
        if count != 0 {
            *out.groups.entry(value).or_default() += count;
            out.count += count;
            *out.sum.get_or_insert(0) += i128::from(value) * i128::from(count);
        }
    }
    Some(out)
}

fn present_ids(page: &Page, optional: bool) -> Option<&[u8]> {
    if !matches!(page.encoding(), Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY) {
        return None;
    }
    let mut data = page.buffer().as_ref();
    let levels = match page {
        Page::DataPage { def_level_encoding, .. } if optional => {
            if *def_level_encoding != Encoding::RLE {
                return None;
            }
            u32::from_le_bytes(take(&mut data, 4)?.try_into().ok()?)
        }
        Page::DataPage { .. } => 0,
        Page::DataPageV2 { num_nulls: 0, rep_levels_byte_len: 0, num_rows,
            def_levels_byte_len, .. } if *num_rows == page.num_values() => *def_levels_byte_len,
        _ => return None,
    };
    if optional {
        // Never trust a footer or page null count alone.
        walk(take(&mut data, levels as usize)?, 1, page.num_values(),
            |level, _, _| (level == 1).then_some(()))?;
    } else if levels != 0 {
        return None;
    }
    Some(data)
}

fn take<'a>(data: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (head, tail) = data.split_at_checked(n)?;
    *data = tail;
    Some(head)
}

// Hybrid RLE headers are unsigned VLQs. A packed group holds eight ids
// in exactly width bytes. Only the last group can contain padding.
fn walk(mut data: &[u8], width: u8, mut left: u32,
    mut visit: impl FnMut(usize, u32, bool) -> Option<()>) -> Option<()> {
    if width > 12 {
        return None;
    }
    let mask = (1u128 << width) - 1;
    while left != 0 {
        let mut header = 0u32;
        for shift in (0..=28).step_by(7) {
            let byte = take(&mut data, 1)?[0];
            if shift == 28 && byte > 15 {
                return None;
            }
            header |= u32::from(byte & 127) << shift;
            if byte < 128 {
                break;
            }
        }
        let n = header >> 1;
        if n == 0 {
            return None;
        }
        if header & 1 == 0 {
            left = left.checked_sub(n)?;
            let mut raw = [0; 2];
            let bytes = take(&mut data, usize::from(width.div_ceil(8)))?;
            raw[..bytes.len()].copy_from_slice(bytes);
            let id = u16::from_le_bytes(raw);
            if u128::from(id) > mask {
                return None;
            }
            visit(usize::from(id), n, true)?;
        } else {
            if n > left.div_ceil(8) {
                return None;
            }
            if width == 0 {
                let count = left.min(n.saturating_mul(8));
                visit(0, count, false)?;
                left -= count;
                continue;
            }
            for _ in 0..n {
                let mut raw = [0; 16];
                let bytes = take(&mut data, usize::from(width))?;
                raw[..bytes.len()].copy_from_slice(bytes);
                let mut bits = u128::from_le_bytes(raw);
                let count = left.min(8);
                for _ in 0..count {
                    visit((bits & mask) as usize, 1, false)?;
                    bits >>= width;
                }
                left -= count;
            }
        }
    }
    data.is_empty().then_some(())
}
