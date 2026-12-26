use proptest::prelude::*;

use super::{contains_bytes, reference_contains};

proptest! {
    #[test]
    fn matches_memmem(haystack: Vec<u8>, needle: Vec<u8>) {
        let a = contains_bytes(&haystack, &needle);
        let b = reference_contains(&haystack, &needle);
        prop_assert_eq!(a, b);
    }

    #[test]
    fn overlapping_aa_in_aaa(flip: bool) {
        let h = b"aaa";
        let n = b"aa";
        prop_assert!(contains_bytes(h, n));
        prop_assert_eq!(contains_bytes(h, n), reference_contains(h, n));
        if flip {
            prop_assert!(!contains_bytes(b"a", n));
        }
    }
}

#[test]
fn empty_needle_matches() {
    assert!(contains_bytes(b"x", b""));
    assert!(reference_contains(b"x", b""));
}

#[test]
fn utf8_and_invalid_bytes() {
    let h = "café酒".as_bytes();
    assert!(contains_bytes(h, "酒".as_bytes()));
    assert!(!contains_bytes(h, b"\xff\xfe"));
}

#[test]
fn needle_longer_than_haystack() {
    assert!(!contains_bytes(b"ab", b"abc"));
}

#[test]
fn single_byte() {
    assert!(contains_bytes(b"abc", b"b"));
    assert!(!contains_bytes(b"abc", b"z"));
}
