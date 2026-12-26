//! Byte-wise substring search for `LIKE '%literal%'` and `contains`, with a first/last-byte
//! prefilter and runtime SIMD dispatch.

mod scalar;

#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
mod simd;

const BATCH: usize = 32;

/// Whether `needle` occurs in `haystack`, matching Arrow's byte-wise `contains` / `%needle%` LIKE.
pub fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return true;
    }
    if haystack.len() < needle.len() {
        return false;
    }
    if needle.len() == 1 {
        return haystack.contains(&needle[0]);
    }
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    if let Some(found) = simd::contains(haystack, needle) {
        return found;
    }
    scalar::contains_prefilter(haystack, needle)
}

/// `memchr` substring finder; reference for differential tests.
pub fn reference_contains(haystack: &[u8], needle: &[u8]) -> bool {
    memchr::memmem::Finder::new(needle).find(haystack).is_some() || needle.is_empty()
}

pub(super) fn verify_candidate(haystack: &[u8], needle: &[u8], pos: usize) -> bool {
    let n = needle.len();
    haystack[pos + n - 1] == needle[n - 1] && haystack[pos..pos + n] == needle[..]
}

#[cfg(test)]
mod tests;
