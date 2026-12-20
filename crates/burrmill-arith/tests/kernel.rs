//! The kernel against exact references: `i128`'s own checked methods at 128 bits, and identities
//! that must hold at every width. Cargo only; Rattle's build takes `src/`, `specs/` and `proofs/`.

use burrmill_arith::*;

type W2 = [u64; 2];
type W3 = [u64; 3];
type W4 = [u64; 4];
type W5 = [u64; 5];

/// xorshift64*, so the tests need no dependency and repeat exactly.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// An `i128` biased toward the edges, where overflow and carries live.
    fn i128(&mut self) -> i128 {
        let r = self.next();
        let raw = ((self.next() as u128) << 64 | self.next() as u128) as i128;
        match r % 8 {
            0 => i128::MAX - (r >> 8) as i128 % 4,
            1 => i128::MIN + (r >> 8) as i128 % 4,
            2 => (r >> 8) as i128 % 5 - 2,
            3 => raw >> ((r >> 8) % 127),
            4 => i64::MAX as i128 + (r >> 8) as i128 % 3 - 1,
            5 => -(1i128 << 64) + (r >> 8) as i128 % 3 - 1,
            _ => raw,
        }
    }

    fn limbs<const K: usize>(&mut self) -> [u64; K] {
        let mut l = [0; K];
        for x in l.iter_mut() {
            *x = match self.next() % 4 {
                0 => 0,
                1 => u64::MAX,
                2 => 1 << 63,
                _ => self.next(),
            };
        }
        l
    }
}

const CASES: usize = 20_000;

#[test]
fn checked_i128_and_i64_match_the_primitives() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for _ in 0..CASES {
        let (a, b) = (rng.i128(), rng.i128());
        assert_eq!(checked_add_i128(a, b), a.checked_add(b));
        assert_eq!(checked_sub_i128(a, b), a.checked_sub(b));
        assert_eq!(checked_mul_i128(a, b), a.checked_mul(b));
        assert_eq!(checked_neg_i128(a), a.checked_neg());
        let (x, y) = (a as i64, b as i64);
        assert_eq!(checked_add_i64(x, y), x.checked_add(y));
        assert_eq!(checked_sub_i64(x, y), x.checked_sub(y));
        assert_eq!(checked_mul_i64(x, y), x.checked_mul(y));
        assert_eq!(checked_neg_i64(x), x.checked_neg());
    }
    assert_eq!(checked_add_i128(i128::MAX, 1), None);
    assert_eq!(checked_add_i128(i128::MIN, -1), None);
    assert_eq!(checked_sub_i128(i128::MIN, 1), None);
    assert_eq!(checked_sub_i128(0, i128::MIN), None);
    assert_eq!(checked_sub_i128(-1, i128::MIN), Some(i128::MAX));
    assert_eq!(checked_neg_i128(i128::MIN), None);
    assert_eq!(checked_neg_i64(i64::MIN), None);
    assert_eq!(checked_mul_i128(i128::MIN, -1), None);
}

#[test]
fn a_refused_sum_keeps_its_value() {
    let half = i128::MAX / 2 + 1;
    let mut s = SumI128::from_value(half);
    assert!(!s.try_add(half), "2^127 does not fit");
    assert_eq!(s.value(), half);
    assert!(s.try_add(-half));
    assert_eq!(s.value(), 0);
    assert_eq!(SumI128::new(), SumI128::default());
    let mut s = SumI128::new();
    assert!(s.try_add(1_000_000_000_000_000_000_000_000_000_000));
    assert!(s.try_add(-1));
    assert_eq!(s.value(), 999_999_999_999_999_999_999_999_999_999);
}

/// `SumI128`'s hand-written `Debug` (lib.rs) prints what `#[derive(Debug)]` printed.
#[test]
fn a_sum_debugs_as_the_derive_did() {
    assert_eq!(
        format!("{:?}", SumI128::from_value(-5)),
        "SumI128 { value: -5 }"
    );
    assert_eq!(
        format!("{:#?}", SumI128::new()),
        "SumI128 {\n    value: 0,\n}"
    );
}

/// At 128 bits the limbs are exactly `i128`, so every operation must agree with it.
#[test]
fn two_limbs_are_exactly_i128() {
    let mut rng = Rng(0xdead_beef_cafe_f00d);
    for _ in 0..CASES {
        let (a, b) = (rng.i128(), rng.i128());
        let (wa, wb) = (W2::from_i128(a), W2::from_i128(b));
        assert_eq!(wa.to_i128(), Some(a));
        assert_eq!(wa.is_negative(), a < 0);
        assert_eq!(wa.is_zero(), a == 0);
        assert_eq!(wa.is_min(), a == i128::MIN);
        assert_eq!(
            wa.checked_add(wb).map(|w| w.to_i128().unwrap()),
            a.checked_add(b)
        );
        assert_eq!(
            wa.checked_sub(wb).map(|w| w.to_i128().unwrap()),
            a.checked_sub(b)
        );
        assert_eq!(
            wa.checked_neg().map(|w| w.to_i128().unwrap()),
            a.checked_neg()
        );
        assert_eq!(wa.wrapping_neg().to_i128(), Some(a.wrapping_neg()));
        let m = rng.next() >> (rng.next() % 64);
        assert_eq!(
            wa.checked_mul_small(m).map(|w| w.to_i128().unwrap()),
            a.checked_mul(m as i128),
            "{a} * {m}"
        );
        let d = rng.next() >> (rng.next() % 64);
        assert_eq!(
            wa.checked_div_small(d).map(|w| w.to_i128().unwrap()),
            if d == 0 { None } else { Some(a / d as i128) },
            "{a} / {d}"
        );
        assert_eq!(
            W2::from_i256_parts(a as u128, if a < 0 { -1 } else { 0 }),
            Some(wa)
        );
        assert_eq!(
            wa.to_i256_parts(),
            Some((a as u128, if a < 0 { -1 } else { 0 }))
        );
    }
    assert_eq!(W2::min_value().to_i128(), Some(i128::MIN));
    assert_eq!(W2::max_value().to_i128(), Some(i128::MAX));
    assert_eq!(W2::from_i256_parts(0, 1), None);
}

fn identities<const K: usize>(seed: u64)
where
    [u64; K]: Limbs + PartialEq + core::fmt::Debug,
{
    let mut rng = Rng(seed);
    let zero = <[u64; K]>::zero();
    let one = <[u64; K]>::from_i128(1);
    let (min, max) = (<[u64; K]>::min_value(), <[u64; K]>::max_value());
    assert_eq!(<[u64; K]>::limb_count(), K);
    assert!(min.is_negative() && min.is_min() && !max.is_negative());
    assert_eq!(max.checked_add(one), None, "MAX + 1");
    assert_eq!(min.checked_sub(one), None, "MIN - 1");
    assert_eq!(min.checked_neg(), None, "-MIN");
    assert_eq!(min.wrapping_neg(), min);
    assert_eq!(max.checked_neg().unwrap().checked_sub(one), Some(min));
    assert_eq!(zero.checked_sub(min), None, "0 - MIN");
    assert_eq!(<[u64; K]>::from_i128(-1).checked_sub(min), Some(max));
    assert_eq!(min.checked_add(max), Some(<[u64; K]>::from_i128(-1)));

    for _ in 0..CASES {
        let (a, b) = (rng.limbs::<K>(), rng.limbs::<K>());
        // The sign rule against an independent one: the carry into the top bit differs from the carry
        // out of it exactly when a signed sum overflows.
        let (r, carry_out) = a.overflowing_add_bits(b);
        let top = K - 1;
        let low = |x: u64| x & !(1 << 63);
        let carry_in = {
            // Carry into bit 64K-1 is the carry out of adding everything below it.
            let mut ma = a;
            let mut mb = b;
            ma[top] = low(ma[top]);
            mb[top] = low(mb[top]);
            ma.overflowing_add_bits(mb).0[top] >> 63 == 1
        };
        assert_eq!(
            a.checked_add(b).is_none(),
            carry_in != carry_out,
            "{a:?} + {b:?}"
        );
        if let Some(s) = a.checked_add(b) {
            assert_eq!(s, r);
            assert_eq!(s.checked_sub(b), Some(a), "(a + b) - b");
        }
        match a.checked_sub(b) {
            Some(d) => assert_eq!(d.checked_add(b), Some(a), "(a - b) + b"),
            None => {
                // a - b overflowed, so b - a overflows or is exactly MAX + 1, that is -MIN.
                if let Some(n) = b.checked_sub(a) {
                    assert!(n.is_min(), "{a:?} - {b:?}");
                }
            }
        }
        match a.checked_neg() {
            Some(n) => {
                assert_eq!(n.checked_neg(), Some(a));
                assert_eq!(a.checked_add(n), Some(zero));
            }
            None => assert!(a.is_min()),
        }
        let (neg, mag) = a.magnitude();
        assert_eq!(neg, a.is_negative());
        assert_eq!(<[u64; K]>::from_magnitude(neg, mag), Some(a));

        let mut bytes = [0u8; 48];
        assert!(a.write_le(&mut bytes));
        assert_eq!(<[u64; K]>::read_le(&bytes[..K * 8]), Some(a));
        assert_eq!(<[u64; K]>::read_le(&bytes[..K * 8 - 1]), None);
        assert!(!a.write_le(&mut [0u8; 7]));

        let d = (rng.next() >> (rng.next() % 64)).max(1);
        let mut q = mag;
        let rem = q.divrem_small(d).unwrap();
        let mut back = q;
        assert!(!back.mul_small_add(d, rem), "q * d + r");
        assert_eq!(back, mag, "q * d + r == n");
        assert!(rem < d);
        if let Some(p) = a.checked_mul_small(d) {
            assert_eq!(p.checked_div_small(d), Some(a), "(a * d) / d");
        }
    }

    // A carry that runs through every limb.
    let mut all_ones_below = [u64::MAX; K];
    all_ones_below[K - 1] = 0;
    let mut want = [0u64; K];
    want[K - 1] = 1;
    assert_eq!(all_ones_below.checked_add(one), Some(want));
    assert_eq!(want.checked_sub(one), Some(all_ones_below));
    assert_eq!(<[u64; K]>::from_i128(-1).checked_add(one), Some(zero));
    let mut z = zero;
    assert_eq!(z.divrem_small(0), None);
    assert_eq!(one.checked_div_small(0), None);
    assert_eq!(min.checked_div_small(1), Some(min));
    assert_eq!(min.checked_mul_small(1), Some(min));
    assert_eq!(min.checked_mul_small(2), None);
}

#[test]
fn identities_at_every_width() {
    identities::<2>(1);
    identities::<3>(2);
    identities::<4>(3);
    identities::<5>(4);
}

/// Widths above 128 bits hold any `i128` sum, and narrow back exactly.
#[test]
fn wider_widths_agree_with_i128_where_it_fits() {
    let mut rng = Rng(0x0123_4567_89ab_cdef);
    for _ in 0..CASES {
        let (a, b) = (rng.i128(), rng.i128());
        let s3 = W3::from_i128(a).checked_add(W3::from_i128(b)).unwrap();
        let s5 = W5::from_i128(a).checked_add(W5::from_i128(b)).unwrap();
        assert_eq!(s3.to_i128(), a.checked_add(b));
        assert_eq!(s5.to_i128(), a.checked_add(b));
        let d3 = W3::from_i128(a).checked_sub(W3::from_i128(b)).unwrap();
        assert_eq!(d3.to_i128(), a.checked_sub(b));
        assert_eq!(s3.checked_sub(W3::from_i128(b)).unwrap().to_i128(), Some(a));
    }
    let w = W3::from_i128(i128::MAX)
        .checked_add(W3::from_i128(i128::MAX))
        .unwrap();
    assert_eq!(w.to_i128(), None);
}

#[test]
fn i256_parts_at_256_and_320_bits() {
    let (lo_max, hi_max) = (u128::MAX, i128::MAX);
    let (lo_min, hi_min) = (0u128, i128::MIN);
    for (lo, hi) in [
        (lo_max, hi_max),
        (lo_min, hi_min),
        (5, 0),
        (u128::MAX, -1),
        (0, 1),
    ] {
        let w4 = W4::from_i256_parts(lo, hi).unwrap();
        assert_eq!(w4.to_i256_parts(), Some((lo, hi)));
        let w5 = W5::from_i256_parts(lo, hi).unwrap();
        assert_eq!(w5.to_i256_parts(), Some((lo, hi)));
    }
    assert_eq!(W4::max_value().to_i256_parts(), Some((lo_max, hi_max)));
    let past = W5::from_i256_parts(lo_max, hi_max)
        .unwrap()
        .checked_add(W5::from_i128(1))
        .unwrap();
    assert_eq!(past.to_i256_parts(), None, "2^255 needs more than 256 bits");
    assert_eq!(W3::from_i256_parts(0, 1), None);
    assert_eq!(
        W3::from_i128(i128::MIN).to_i256_parts(),
        Some((1 << 127, -1))
    );
    // Five copies of 2^256 - 1 sum and come back exactly at 320 bits.
    let big = [u64::MAX, u64::MAX, u64::MAX, u64::MAX, 0];
    let mut s = W5::zero();
    for _ in 0..6 {
        s = s.checked_add(big).unwrap();
    }
    for _ in 0..6 {
        s = s.checked_sub(big).unwrap();
    }
    assert_eq!(s, W5::zero());
}
