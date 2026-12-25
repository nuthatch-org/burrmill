//! Selection vectors: the rows a mask keeps, as `u32` indices, and the way back to a mask.
//! Neither loop branches on whether a given row is kept.

use arrow::buffer::{BooleanBuffer, Buffer};

/// The positions of `mask`'s set bits, in order.
pub(super) fn indices(mask: &BooleanBuffer) -> Vec<u32> {
    const STEP: usize = 8;
    let count = mask.count_set_bits();
    let mut out = vec![0u32; count + STEP];
    let mut at = 0;
    for (chunk, mut word) in mask.bit_chunks().iter_padded().enumerate() {
        let base = chunk as u32 * 64;
        let end = at + word.count_ones() as usize;
        // Eight writes whether or not eight bits are left: the spares are overwritten by the
        // next word or cut off.
        let mut next = at;
        while word != 0 {
            for slot in &mut out[next..next + STEP] {
                *slot = base + word.trailing_zeros();
                word &= word.wrapping_sub(1);
            }
            next += STEP;
        }
        at = end;
    }
    out.truncate(count);
    out
}

/// A mask of `len` rows with row `index[k]` set where bit `k` of `keep` is.
pub(super) fn scatter(len: usize, index: &[u32], keep: &BooleanBuffer) -> BooleanBuffer {
    debug_assert_eq!(index.len(), keep.len());
    let mut words = vec![0u64; len.div_ceil(64)];
    for (rows, bits) in index.chunks(64).zip(keep.bit_chunks().iter_padded()) {
        for (k, &row) in rows.iter().enumerate() {
            words[row as usize / 64] |= ((bits >> k) & 1) << (row % 64);
        }
    }
    BooleanBuffer::new(Buffer::from_vec(words), 0, len)
}

#[cfg(test)]
mod tests {
    use arrow::buffer::BooleanBuffer;

    use super::{indices, scatter};

    const LENGTHS: [usize; 9] = [0, 1, 7, 63, 64, 65, 1024, 4095, 4096];

    /// Empty, full, one row in seven, all but one in seven, and alternate runs of 64.
    fn masks(len: usize) -> impl Iterator<Item = BooleanBuffer> {
        let shapes: [fn(usize) -> bool; 5] = [
            |_| false,
            |_| true,
            |i| i % 7 == 3,
            |i| i % 7 != 3,
            |i| (i / 64) % 2 == 1,
        ];
        shapes.into_iter().flat_map(move |set| {
            // At an offset too: a sliced batch's mask does not start on a word.
            [0, 3, 64, 67].map(|at| BooleanBuffer::collect_bool(at + len, set).slice(at, len))
        })
    }

    #[test]
    fn indices_are_the_set_positions() {
        for len in LENGTHS {
            for mask in masks(len) {
                let expected: Vec<u32> = (0..len as u32)
                    .filter(|&i| mask.value(i as usize))
                    .collect();
                assert_eq!(indices(&mask), expected, "len {len}");
            }
        }
    }

    #[test]
    fn scatter_puts_each_kept_bit_back_on_its_row() {
        for len in LENGTHS {
            for mask in masks(len) {
                let index = indices(&mask);
                for keep in masks(index.len()) {
                    let mut expected = vec![false; len];
                    for (k, &row) in index.iter().enumerate() {
                        expected[row as usize] = keep.value(k);
                    }
                    let got = scatter(len, &index, &keep);
                    assert_eq!(got, BooleanBuffer::from(expected), "len {len}");
                }
            }
        }
    }
}
