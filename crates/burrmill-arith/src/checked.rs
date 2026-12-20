//! Checked 64- and 128-bit integer arithmetic: an answer, or `None` where the exact result does not
//! fit. Never a wrapped value.
//!
//! These wrap the primitive `checked_*` methods. Rattle's `core` gives those methods their
//! contracts (`result ≡ some (a + b)` when the sum fits, `none` otherwise), so the claim stated for
//! the kernel in `specs/` is the library's claim, here under names that Burrmill's callers share.
//!
//! This file is compiled by both Cargo and Rattle (see the crate's README). Rattle reads a `.rs`
//! file in its Rust dialect, which can hold no contract, so the crate's marks come from the
//! Rattle root `lib.rt`. Nothing here may panic, loop, index or cast.

/// `a + b`, or `None` if the sum leaves `i128`.
#[inline]
pub fn checked_add_i128(a: i128, b: i128) -> Option<i128> {
    a.checked_add(b)
}

/// `a - b`, or `None` if the difference leaves `i128`.
#[inline]
pub fn checked_sub_i128(a: i128, b: i128) -> Option<i128> {
    a.checked_sub(b)
}

/// `-v`, or `None` for `i128::MIN`, which has no positive counterpart.
#[inline]
pub fn checked_neg_i128(v: i128) -> Option<i128> {
    v.checked_neg()
}

/// `a * b`, or `None` if the product leaves `i128`.
#[inline]
pub fn checked_mul_i128(a: i128, b: i128) -> Option<i128> {
    a.checked_mul(b)
}

/// `a + b`, or `None` if the sum leaves `i64`.
#[inline]
pub fn checked_add_i64(a: i64, b: i64) -> Option<i64> {
    a.checked_add(b)
}

/// `a - b`, or `None` if the difference leaves `i64`.
#[inline]
pub fn checked_sub_i64(a: i64, b: i64) -> Option<i64> {
    a.checked_sub(b)
}

/// `-v`, or `None` for `i64::MIN`.
#[inline]
pub fn checked_neg_i64(v: i64) -> Option<i64> {
    v.checked_neg()
}

/// `a * b`, or `None` if the product leaves `i64`.
#[inline]
pub fn checked_mul_i64(a: i64, b: i64) -> Option<i64> {
    a.checked_mul(b)
}

/// An accumulator that refuses to leave `i128`.
///
/// On a refused add the running value is unchanged, so a caller can report it.
///
/// Its `Debug` impl is in `lib.rs`, Cargo's root: Rattle's `core` has no `Debug`, so this shared
/// file can't derive it.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct SumI128 {
    value: i128,
}

impl SumI128 {
    /// An empty sum, 0.
    #[inline]
    pub const fn new() -> SumI128 {
        SumI128 { value: 0 }
    }

    /// A sum that starts at `value`.
    #[inline]
    pub const fn from_value(value: i128) -> SumI128 {
        SumI128 { value }
    }

    /// Adds `v`. False if the sum would leave `i128`, and then the sum is unchanged.
    #[inline]
    pub fn try_add(&mut self, v: i128) -> bool {
        match self.value.checked_add(v) {
            Some(s) => {
                self.value = s;
                true
            }
            None => false,
        }
    }

    /// The sum so far.
    #[inline]
    pub const fn value(self) -> i128 {
        self.value
    }
}
