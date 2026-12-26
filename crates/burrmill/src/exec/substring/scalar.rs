use super::{BATCH, verify_candidate};

/// Scalar first/last-byte prefilter; resumes one byte after a failed full match.
pub(crate) fn contains_prefilter(haystack: &[u8], needle: &[u8]) -> bool {
    let n = needle.len();
    let first = needle[0];
    let last = needle[n - 1];
    let end = haystack.len() - n;
    let mut i = 0usize;
    while i <= end {
        let chunk = (end - i + 1).min(BATCH);
        let mut at = 0usize;
        while at < chunk {
            let pos = i + at;
            if haystack[pos] != first || haystack[pos + n - 1] != last {
                at += 1;
                continue;
            }
            if verify_candidate(haystack, needle, pos) {
                return true;
            }
            i = pos + 1;
            break;
        }
        if at == chunk {
            i += chunk;
        }
    }
    false
}
