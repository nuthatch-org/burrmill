//! Fixed-width two's complement integers of 2 to 5 little-endian 64-bit limbs.
//!
//! A value is a plain `[u64; K]`, limb 0 least significant, and its integer is the two's
//! complement reading of those `64 K` bits. The [`Limbs`] trait gives each width the same
//! operations, so Burrmill's generic `Wide<N>` can delegate here with a `[u64; N]: Limbs` bound.
//!
//! **Why the code is shaped like this.** This file is compiled by Cargo and by Rattle (see the
//! crate's README). Rattle's Rust dialect turns each `+`, `-`, `*`, `/`, index and slice into a
//! check that aborts, and the crate is `#![total]` from its Rattle root, so each such check is a
//! goal: the abort must be unreachable. So the limb chains are unrolled by a macro, every index is a
//! literal into a fixed array, every limb operation is a `wrapping_`, `overflowing_` or
//! `checked_` method, and nothing loops. What is left to prove of the code is that a literal index
//! is below the array's length, and the byte offsets below a slice's length that the same function
//! has just checked. Functional claims (each `checked_` operation returns the exact integer when it
//! fits, and `None` when it doesn't) are stated in `specs/`.

/// The sign bit of the top limb.
const SIGN: u64 = 1 << 63;

/// A carry as a limb.
#[inline]
fn bit(c: bool) -> u64 {
    if c {
        1
    } else {
        0
    }
}

/// The limb above one whose top bit is its sign: all ones if that bit is set, else 0.
#[inline]
fn sign_extension(l: u64) -> u64 {
    if l >> 63 == 1 {
        u64::MAX
    } else {
        0
    }
}

/// The little-endian `u64` at byte `o` of `b`, or `None` if fewer than 8 bytes are left there.
#[inline]
fn read_limb(b: &[u8], o: usize) -> Option<u64> {
    if o > b.len() || b.len() - o < 8 {
        return None;
    }
    Some(u64::from_le_bytes([
        b[o],
        b[o + 1],
        b[o + 2],
        b[o + 3],
        b[o + 4],
        b[o + 5],
        b[o + 6],
        b[o + 7],
    ]))
}

/// Writes `v` little-endian at byte `o` of `out`. False, writing nothing, if fewer than 8 bytes are
/// left there.
#[inline]
fn write_limb(out: &mut [u8], o: usize, v: u64) -> bool {
    if o > out.len() || out.len() - o < 8 {
        return false;
    }
    let b = v.to_le_bytes();
    out[o] = b[0];
    out[o + 1] = b[1];
    out[o + 2] = b[2];
    out[o + 3] = b[3];
    out[o + 4] = b[4];
    out[o + 5] = b[5];
    out[o + 6] = b[6];
    out[o + 7] = b[7];
    true
}

/// A fixed-width two's complement integer, as an array of little-endian 64-bit limbs.
///
/// Implemented for `[u64; 2]`, `[u64; 3]`, `[u64; 4]` and `[u64; 5]`: 128, 192, 256 and 320 bits.
pub trait Limbs: Copy {
    /// The number of limbs.
    fn limb_count() -> usize;

    /// 0.
    fn zero() -> Self;

    /// The least value, `-2^(64K-1)`: only the sign bit set.
    fn min_value() -> Self;

    /// The greatest value, `2^(64K-1) - 1`: every bit but the sign bit set.
    fn max_value() -> Self;

    /// True if the sign bit is set.
    fn is_negative(&self) -> bool;

    /// True if every limb is 0.
    fn is_zero(&self) -> bool;

    /// True if this is [`Limbs::min_value`], which has no positive counterpart.
    fn is_min(&self) -> bool;

    /// The sum of the two bit patterns modulo `2^(64K)`, and the carry out of the top limb.
    fn overflowing_add_bits(self, o: Self) -> (Self, bool);

    /// The two's complement negation modulo `2^(64K)`, so `min_value` maps to itself.
    fn wrapping_neg(self) -> Self;

    /// The value with its sign bit flipped: `self + 2^(64K-1)` modulo `2^(64K)`.
    fn flip_sign_bit(self) -> Self;

    /// `v`, sign-extended.
    fn from_i128(v: i128) -> Self;

    /// The value as an `i128`, or `None` if it is outside that range.
    fn to_i128(self) -> Option<i128>;

    /// The value as the low and high halves of a 256-bit integer, or `None` outside that range.
    ///
    /// The 128- and 192-bit widths go through `i128`, which for 192 bits refuses magnitudes from
    /// 2^127 up. Burrmill converts 256-bit values only at 320 bits, so it never meets that.
    #[inline]
    fn to_i256_parts(self) -> Option<(u128, i128)> {
        self.to_i128().map(i128_to_i256)
    }

    /// The 256-bit integer `hi * 2^128 + lo`, or `None` if it does not fit in this width. The
    /// 128- and 192-bit widths go through `i128`, as [`Limbs::to_i256_parts`] does.
    #[inline]
    fn from_i256_parts(lo: u128, hi: i128) -> Option<Self> {
        i256_to_i128(lo, hi).map(Self::from_i128)
    }

    /// Reads `8K` little-endian bytes from the front of `b`, or `None` if `b` is shorter.
    fn read_le(b: &[u8]) -> Option<Self>;

    /// Writes `8K` little-endian bytes to the front of `out`. False if `out` is shorter, and then
    /// only the limbs that fit are written.
    fn write_le(&self, out: &mut [u8]) -> bool;

    /// `self * m + a` on the unsigned reading, in place, modulo `2^(64K)`. True if the exact result
    /// did not fit, that is, on a carry out of the top limb.
    fn mul_small_add(&mut self, m: u64, a: u64) -> bool;

    /// Divides the unsigned reading by `d` in place, truncating, and returns the remainder. `None`,
    /// changing nothing, if `d` is 0.
    fn divrem_small(&mut self, d: u64) -> Option<u64>;

    /// `self + o`, or `None` if the exact sum is outside this width.
    ///
    /// Two's complement addition overflows exactly when both operands have the same sign and the
    /// wrapped sum has the other one.
    #[inline]
    fn checked_add(self, o: Self) -> Option<Self> {
        let (r, _) = self.overflowing_add_bits(o);
        let sign = self.is_negative();
        if sign == o.is_negative() && r.is_negative() != sign {
            None
        } else {
            Some(r)
        }
    }

    /// `-self`, or `None` for [`Limbs::min_value`].
    #[inline]
    fn checked_neg(self) -> Option<Self> {
        if self.is_min() {
            None
        } else {
            Some(self.wrapping_neg())
        }
    }

    /// `self - o`, or `None` if the exact difference is outside this width.
    #[inline]
    fn checked_sub(self, o: Self) -> Option<Self> {
        match o.checked_neg() {
            Some(n) => self.checked_add(n),
            // x - MIN = x + 2^(64K-1), which fits only when x is negative.
            None => {
                if self.is_negative() {
                    Some(self.flip_sign_bit())
                } else {
                    None
                }
            }
        }
    }

    /// The sign, and the magnitude as an unsigned value. `min_value` maps to itself, whose limbs
    /// read as `2^(64K-1)` unsigned.
    #[inline]
    fn magnitude(self) -> (bool, Self) {
        if self.is_negative() {
            (true, self.wrapping_neg())
        } else {
            (false, self)
        }
    }

    /// The value with sign `neg` and unsigned magnitude `mag`, or `None` if it does not fit.
    #[inline]
    fn from_magnitude(neg: bool, mag: Self) -> Option<Self> {
        if neg {
            if mag.is_negative() {
                if mag.is_min() {
                    Some(mag)
                } else {
                    None
                }
            } else {
                Some(mag.wrapping_neg())
            }
        } else if mag.is_negative() {
            None
        } else {
            Some(mag)
        }
    }

    /// `self * m`, or `None` if the exact product is outside this width.
    #[inline]
    fn checked_mul_small(self, m: u64) -> Option<Self> {
        let (neg, mut mag) = self.magnitude();
        if mag.mul_small_add(m, 0) {
            return None;
        }
        Self::from_magnitude(neg, mag)
    }

    /// `self / d`, truncating toward zero, or `None` if `d` is 0. Every other quotient fits, since
    /// its magnitude is at most the dividend's.
    #[inline]
    fn checked_div_small(self, d: u64) -> Option<Self> {
        let (neg, mut mag) = self.magnitude();
        match mag.divrem_small(d) {
            Some(_) => Self::from_magnitude(neg, mag),
            None => None,
        }
    }
}

/// Implements [`Limbs`] for `[u64; $k]`.
///
/// `$top` is the top limb's index, `[$i]` every index ascending, `[$r]` every index descending, and
/// `[$hi2]` the indices from 2 up, the limbs that must be sign extension for the value to fit in an
/// `i128`. `$($wide)*` are the methods that a width of at least 256 bits overrides.
macro_rules! limbs {
    ($k:literal, $top:literal, [$($i:literal),*], [$($r:literal),*], [$($hi2:literal),*] $(, { $($wide:tt)* })?) => {
        impl Limbs for [u64; $k] {
            #[inline]
            fn limb_count() -> usize {
                $k
            }

            #[inline]
            fn zero() -> Self {
                [0; $k]
            }

            #[inline]
            fn min_value() -> Self {
                let mut l = [0; $k];
                l[$top] = SIGN;
                l
            }

            #[inline]
            fn max_value() -> Self {
                let mut l = [u64::MAX; $k];
                l[$top] = !SIGN;
                l
            }

            #[inline]
            fn is_negative(&self) -> bool {
                self[$top] >> 63 == 1
            }

            #[inline]
            fn is_zero(&self) -> bool {
                true $(&& self[$i] == 0)*
            }

            #[inline]
            fn is_min(&self) -> bool {
                let mut rest = *self;
                rest[$top] = 0;
                self[$top] == SIGN && rest.is_zero()
            }

            #[inline]
            fn overflowing_add_bits(self, o: Self) -> (Self, bool) {
                let mut r = [0u64; $k];
                let mut carry = false;
                $(
                    let (s1, c1) = self[$i].overflowing_add(o[$i]);
                    let (s2, c2) = s1.overflowing_add(bit(carry));
                    r[$i] = s2;
                    carry = c1 | c2;
                )*
                (r, carry)
            }

            #[inline]
            fn wrapping_neg(self) -> Self {
                let mut r = [0u64; $k];
                let mut carry = true;
                $(
                    let (s, c) = (!self[$i]).overflowing_add(bit(carry));
                    r[$i] = s;
                    carry = c;
                )*
                let _ = carry;
                r
            }

            #[inline]
            fn flip_sign_bit(self) -> Self {
                let mut r = self;
                r[$top] ^= SIGN;
                r
            }

            #[inline]
            fn from_i128(v: i128) -> Self {
                let lo = v as u128;
                let sign = if v < 0 { u64::MAX } else { 0 };
                let mut l = [sign; $k];
                l[0] = lo as u64;
                l[1] = (lo >> 64) as u64;
                l
            }

            #[inline]
            fn to_i128(self) -> Option<i128> {
                if !(true $(&& self[$hi2] == sign_extension(self[1]))*) {
                    return None;
                }
                Some((self[0] as u128 | ((self[1] as u128) << 64)) as i128)
            }

            #[inline]
            fn read_le(b: &[u8]) -> Option<Self> {
                Some([$(
                    match read_limb(b, $i * 8) {
                        Some(l) => l,
                        None => return None,
                    },
                )*])
            }

            #[inline]
            fn write_le(&self, out: &mut [u8]) -> bool {
                true $(&& write_limb(out, $i * 8, self[$i]))*
            }

            #[inline]
            fn mul_small_add(&mut self, m: u64, a: u64) -> bool {
                // Each step is below 2^128: (2^64 - 1)^2 + (2^64 - 1) = 2^128 - 2^64. So the
                // wrapping operations never wrap; they are spelled so to leave no goal.
                let m = m as u128;
                let mut carry = a as u128;
                $(
                    let p = (self[$i] as u128).wrapping_mul(m).wrapping_add(carry);
                    self[$i] = p as u64;
                    carry = p >> 64;
                )*
                carry != 0
            }

            #[inline]
            fn divrem_small(&mut self, d: u64) -> Option<u64> {
                if d == 0 {
                    return None;
                }
                let d = d as u128;
                let mut rem = 0u128;
                $(
                    // rem < d < 2^64, so the shift loses nothing and the quotient fits a limb.
                    let cur = (rem << 64) | (self[$r] as u128);
                    let q = match cur.checked_div(d) {
                        Some(q) => q,
                        None => return None,
                    };
                    rem = match cur.checked_rem(d) {
                        Some(m) => m,
                        None => return None,
                    };
                    self[$r] = q as u64;
                )*
                Some(rem as u64)
            }

            $($($wide)*)?

        }
    };
}

limbs!(2, 1, [0, 1], [1, 0], []);
limbs!(3, 2, [0, 1, 2], [2, 1, 0], [2]);
limbs!(4, 3, [0, 1, 2, 3], [3, 2, 1, 0], [2, 3], {
    #[inline]
    fn to_i256_parts(self) -> Option<(u128, i128)> {
        Some(i256_parts(self[0], self[1], self[2], self[3]))
    }

    #[inline]
    fn from_i256_parts(lo: u128, hi: i128) -> Option<Self> {
        let (l0, l1, l2, l3) = i256_limbs(lo, hi);
        Some([l0, l1, l2, l3])
    }
});
limbs!(5, 4, [0, 1, 2, 3, 4], [4, 3, 2, 1, 0], [2, 3, 4], {
    #[inline]
    fn to_i256_parts(self) -> Option<(u128, i128)> {
        if self[4] != sign_extension(self[3]) {
            return None;
        }
        Some(i256_parts(self[0], self[1], self[2], self[3]))
    }

    #[inline]
    fn from_i256_parts(lo: u128, hi: i128) -> Option<Self> {
        let (l0, l1, l2, l3) = i256_limbs(lo, hi);
        let sign = if hi < 0 { u64::MAX } else { 0 };
        Some([l0, l1, l2, l3, sign])
    }
});

/// The halves of the 256-bit integer whose limbs are `l0` to `l3`.
#[inline]
fn i256_parts(l0: u64, l1: u64, l2: u64, l3: u64) -> (u128, i128) {
    let lo = l0 as u128 | ((l1 as u128) << 64);
    let hi = (l2 as u128 | ((l3 as u128) << 64)) as i128;
    (lo, hi)
}

/// The four limbs of the 256-bit integer `hi * 2^128 + lo`.
#[inline]
fn i256_limbs(lo: u128, hi: i128) -> (u64, u64, u64, u64) {
    let hu = hi as u128;
    (lo as u64, (lo >> 64) as u64, hu as u64, (hu >> 64) as u64)
}

/// The 256-bit integer `hi * 2^128 + lo` as an `i128`, or `None` if it is outside that range.
///
#[inline]
fn i256_to_i128(lo: u128, hi: i128) -> Option<i128> {
    let v = lo as i128;
    if (v < 0 && hi == -1) || (v >= 0 && hi == 0) {
        Some(v)
    } else {
        None
    }
}

/// The `i128` `v` as the halves of a 256-bit integer.
#[inline]
fn i128_to_i256(v: i128) -> (u128, i128) {
    (v as u128, if v < 0 { -1 } else { 0 })
}
