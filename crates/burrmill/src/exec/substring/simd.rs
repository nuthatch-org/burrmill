use super::{scalar, verify_candidate};

#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::*;

#[cfg(target_arch = "aarch64")]
use std::arch::aarch64::*;

pub(crate) fn contains(haystack: &[u8], needle: &[u8]) -> Option<bool> {
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: AVX2 was detected before calling `contains_avx2`.
            return Some(unsafe { contains_avx2(haystack, needle) });
        }
        if std::arch::is_x86_feature_detected!("sse2") {
            // SAFETY: SSE2 was detected before calling `contains_sse2`.
            return Some(unsafe { contains_sse2(haystack, needle) });
        }
        None
    }
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: NEON loads are bounded by `end`; aarch64 always has NEON.
        return Some(unsafe { contains_neon(haystack, needle) });
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    {
        let _ = (haystack, needle);
        None
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn contains_avx2(haystack: &[u8], needle: &[u8]) -> bool {
    // SAFETY: AVX2 intrinsics only run after feature detection; loads stay inside `haystack`.
    unsafe {
        simd_chunked(
            haystack,
            needle,
            |i| {
                // SAFETY: caller keeps `i` within `haystack` for 32-byte windows.
                _mm256_loadu_si256(haystack.as_ptr().add(i) as *const __m256i)
            },
            |vec, byte| _mm256_cmpeq_epi8(vec, _mm256_set1_epi8(byte as i8)),
            |a, b| _mm256_and_si256(a, b),
            |v| _mm256_movemask_epi8(v) as u32,
            32,
        )
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse2")]
unsafe fn contains_sse2(haystack: &[u8], needle: &[u8]) -> bool {
    // SAFETY: SSE2 intrinsics only run after feature detection; loads stay inside `haystack`.
    unsafe {
        simd_chunked(
            haystack,
            needle,
            |i| {
                // SAFETY: caller keeps `i` within `haystack` for 16-byte windows.
                _mm_loadu_si128(haystack.as_ptr().add(i) as *const __m128i)
            },
            |vec, byte| _mm_cmpeq_epi8(vec, _mm_set1_epi8(byte as i8)),
            |a, b| _mm_and_si128(a, b),
            |v| _mm_movemask_epi8(v) as u32,
            16,
        )
    }
}

#[cfg(target_arch = "aarch64")]
unsafe fn neon_movemask(v: uint8x16_t) -> u16 {
    // SAFETY: v is a comparison mask of 0 or 0xff bytes only.
    let nibble = vshrn_n_u16(vreinterpretq_u16_u8(vshrq_n_u8(v, 4)), 4);
    vget_lane_u16(vreinterpret_u16_u8(nibble), 0) as u16
}

#[cfg(target_arch = "aarch64")]
unsafe fn contains_neon(haystack: &[u8], needle: &[u8]) -> bool {
    // SAFETY: NEON loads are bounded by `end`; aarch64 always has NEON.
    unsafe {
        simd_chunked(
            haystack,
            needle,
            |i| {
                // SAFETY: caller keeps `i` within `haystack` for 16-byte windows.
                vld1q_u8(haystack.as_ptr().add(i))
            },
            |vec, byte| vceqq_u8(vec, vdupq_n_u8(byte)),
            |a, b| vandq_u8(a, b),
            |v| neon_movemask(v) as u32,
            16,
        )
    }
}

#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
unsafe fn simd_chunked<V, Load, Cmp, And, Mask>(
    haystack: &[u8],
    needle: &[u8],
    load: Load,
    cmp_eq: Cmp,
    and: And,
    to_mask: Mask,
    lanes: u32,
) -> bool
where
    Load: Fn(usize) -> V,
    Cmp: Fn(V, u8) -> V,
    And: Fn(V, V) -> V,
    Mask: Fn(V) -> u32,
{
    let n = needle.len();
    let first = needle[0];
    let last = needle[n - 1];
    let end = haystack.len() - n;
    let width = lanes as usize;
    let mut i = 0usize;
    while i <= end {
        let remaining = end - i + 1;
        if remaining < width {
            return scalar::contains_prefilter(&haystack[i..], needle);
        }
        let head = load(i);
        let tail = load(i + n - 1);
        let mut mask = to_mask(and(cmp_eq(head, first), cmp_eq(tail, last)));
        while mask != 0 {
            let bit = mask.trailing_zeros();
            if bit >= lanes {
                break;
            }
            let pos = i + bit as usize;
            if verify_candidate(haystack, needle, pos) {
                return true;
            }
            i = pos + 1;
            mask &= !(1u32 << bit);
        }
        i += width;
    }
    false
}
