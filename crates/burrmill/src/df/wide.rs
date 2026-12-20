//! A fixed-width two's complement integer of `N` 64-bit limbs, little-endian.
//!
//! The checked sums pick the width from the input: 2 limbs for 64-bit integers, 3 for Decimal128,
//! 5 for Decimal256 and text. Each is wide enough that 2^63 inputs cannot leave it, so the
//! accumulator never refuses in practice; only the final narrowing does.

use arrow::datatypes::i256;
use burrmill_arith::Limbs;

/// The limbs and their arithmetic are `burrmill-arith`'s, the kernel that a local Rattle build checks for totality and
/// that Cargo builds from the same source; `[u64; N]: Limbs` holds for N from 2 to 5. What is left
/// here is the bridge to Arrow's `i256` and the text forms.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Wide<const N: usize>(pub [u64; N]);

impl<const N: usize> Default for Wide<N> {
    fn default() -> Self {
        Self::ZERO
    }
}

impl<const N: usize> Wide<N> {
    pub const ZERO: Self = Wide([0; N]);
    pub const BYTES: usize = N * 8;
}

impl<const N: usize> Wide<N>
where
    [u64; N]: Limbs,
{
    pub fn checked_add(self, o: Self) -> Option<Self> {
        self.0.checked_add(o.0).map(Wide)
    }

    pub fn checked_neg(self) -> Option<Self> {
        self.0.checked_neg().map(Wide)
    }

    pub fn checked_sub(self, o: Self) -> Option<Self> {
        self.0.checked_sub(o.0).map(Wide)
    }

    pub fn from_i128(v: i128) -> Self {
        Wide(<[u64; N]>::from_i128(v))
    }

    pub fn from_i256(v: i256) -> Self {
        let (lo, hi) = v.to_parts();
        Wide(
            <[u64; N]>::from_i256_parts(lo, hi)
                .expect("an i256 is read only into 256 bits or more"),
        )
    }

    pub fn to_i128(self) -> Option<i128> {
        self.0.to_i128()
    }

    pub fn to_i256(self) -> Option<i256> {
        self.0
            .to_i256_parts()
            .map(|(lo, hi)| i256::from_parts(lo, hi))
    }

    pub fn write_le(&self, out: &mut [u8]) {
        assert!(self.0.write_le(out), "{} bytes", Self::BYTES);
    }

    pub fn from_le(b: &[u8]) -> Self {
        Wide(<[u64; N]>::read_le(b).expect("8 bytes"))
    }

    /// Sign and unsigned magnitude. MIN maps to itself, whose limbs read as 2^(64N-1) unsigned.
    fn magnitude(self) -> (bool, [u64; N]) {
        self.0.magnitude()
    }

    fn from_magnitude(neg: bool, mag: [u64; N]) -> Option<Self> {
        <[u64; N]>::from_magnitude(neg, mag).map(Wide)
    }

    pub fn checked_mul_small(self, m: u64) -> Option<Self> {
        self.0.checked_mul_small(m).map(Wide)
    }

    /// Division by a small positive divisor, truncating toward zero.
    pub fn div_small(self, d: u64) -> Self {
        Wide(self.0.checked_div_small(d).expect("a divisor above 0"))
    }

    /// Integer text as DuckDB's `TRY_CAST(... AS HUGEINT)` and `AS DECIMAL(38,0)` read it (see
    /// [`duck_number`]), exactly and without DuckDB's range: `Ok(None)` for text that is not a
    /// number, which DuckDB reads as NULL, and an error only for a value past `N * 64` bits.
    pub fn parse_integer(s: &str) -> Result<Option<Self>, String> {
        let Some(n) = duck_number(s) else {
            return Ok(None);
        };
        let too_big = || format!("does not fit in {} bits: {s:?}", N * 64);
        let mut mag = [0u64; N];
        for &d in &n.digits {
            if mag.mul_small_add(10, d as u64) {
                return Err(too_big());
            }
        }
        if mag.iter().any(|&l| l != 0) {
            for _ in 0..n.zeros {
                if mag.mul_small_add(10, 0) {
                    return Err(too_big());
                }
            }
        }
        if n.round_up && mag.mul_small_add(1, 1) {
            return Err(too_big());
        }
        let neg = n.neg && mag.iter().any(|&l| l != 0);
        Self::from_magnitude(neg, mag).map(Some).ok_or_else(too_big)
    }

    /// Canonical text only: `0` or `-?[1-9][0-9]*`. Anything else is refused by name.
    pub fn parse_canonical(s: &str) -> Result<Self, String> {
        let (neg, digits) = match s.strip_prefix('-') {
            Some(d) => (true, d),
            None => (false, s),
        };
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("not a canonical decimal integer: {s:?}"));
        }
        if (digits.len() > 1 && digits.starts_with('0')) || (neg && digits == "0") {
            return Err(format!(
                "not a canonical decimal integer (leading zero or negative zero): {s:?}"
            ));
        }
        let mut mag = [0u64; N];
        for b in digits.bytes() {
            if mag.mul_small_add(10, (b - b'0') as u64) {
                return Err(format!("does not fit in {} bits: {s:?}", N * 64));
            }
        }
        Self::from_magnitude(neg, mag)
            .ok_or_else(|| format!("does not fit in {} bits: {s:?}", N * 64))
    }
}

/// A number as DuckDB's integer casts read text, before it is fitted to a type: `digits` then
/// `zeros` more zeros, plus one if `round_up`, negated if `neg`.
pub struct DuckNumber {
    pub neg: bool,
    pub digits: Vec<u8>,
    pub zeros: u32,
    pub round_up: bool,
}

/// DuckDB's grammar, as measured with `duck-eval`: surrounding whitespace, a sign, digits with
/// underscores between them, an optional fraction and exponent, rounded half away from zero on the
/// first digit dropped. No `0x` (HUGEINT and DECIMAL do not read it; the 64-bit casts do, apart).
pub fn duck_number(s: &str) -> Option<DuckNumber> {
    let t = s.trim_matches(|c: char| c.is_ascii_whitespace());
    let (neg, t) = match t.as_bytes().first()? {
        b'-' => (true, &t[1..]),
        b'+' => (false, &t[1..]),
        _ => (false, t),
    };
    let part = |p: &str| {
        p.is_empty()
            || (!p.starts_with('_')
                && !p.ends_with('_')
                && !p.contains("__")
                && p.chars().all(|c| c.is_ascii_digit() || c == '_'))
    };
    let (mantissa, exp) = match t.find(['e', 'E']) {
        Some(i) => {
            let e = &t[i + 1..];
            let digits = e.strip_prefix(['-', '+']).unwrap_or(e);
            if digits.is_empty() || !part(digits) {
                return None;
            }
            (&t[..i], e.replace('_', "").parse::<i16>().ok()?)
        }
        None => (t, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if int.is_empty() && frac.is_empty() || !part(int) || !part(frac) {
        return None;
    }
    let all: Vec<u8> = int
        .chars()
        .chain(frac.chars())
        .filter(|&c| c != '_')
        .map(|c| c as u8 - b'0')
        .collect();
    let point = i64::from(exp) - frac.chars().filter(|&c| c != '_').count() as i64;
    if point >= 0 {
        return Some(DuckNumber {
            neg,
            digits: all,
            zeros: point.min(u32::MAX as i64) as u32,
            round_up: false,
        });
    }
    let drop = point.unsigned_abs() as usize;
    let cut = all.len().saturating_sub(drop);
    // The first digit dropped decides, and it exists only if the point stays within the digits.
    let round_up = drop <= all.len() && all[cut] >= 5;
    Some(DuckNumber {
        neg,
        digits: all[..cut].to_vec(),
        zeros: 0,
        round_up,
    })
}

impl<const N: usize> std::fmt::Display for Wide<N>
where
    [u64; N]: Limbs,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (neg, mut mag) = self.magnitude();
        if mag.iter().all(|&l| l == 0) {
            return f.write_str("0");
        }
        let mut chunks = Vec::new();
        while mag.iter().any(|&l| l != 0) {
            chunks.push(
                mag.divrem_small(10_000_000_000_000_000_000)
                    .expect("a divisor above 0"),
            );
        }
        if neg {
            f.write_str("-")?;
        }
        write!(f, "{}", chunks.last().expect("non-zero"))?;
        for c in chunks.iter().rev().skip(1) {
            write!(f, "{c:019}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type I320 = Wide<5>;

    const U256_MAX: &str =
        "115792089237316195423570985008687907853269984665640564039457584007913129639935";

    #[test]
    fn round_trips() {
        for s in [
            "0",
            "1",
            "-1",
            "9223372036854775807",
            "-9223372036854775808",
            U256_MAX,
        ] {
            assert_eq!(I320::parse_canonical(s).unwrap().to_string(), s);
        }
        let v = I320::from_i128(i128::MIN);
        assert_eq!(v.to_string(), i128::MIN.to_string());
        assert_eq!(v.to_i128(), Some(i128::MIN));
        let max = I320::from_i128(i128::MAX);
        assert_eq!(max.checked_add(I320::from_i128(1)).unwrap().to_i128(), None);
        assert_eq!(
            Wide::<2>::from_i128(i128::MIN).to_string(),
            i128::MIN.to_string()
        );
    }

    #[test]
    fn narrow_widths_refuse_at_their_edge() {
        let max = Wide::<2>::from_i128(i128::MAX);
        assert_eq!(max.checked_add(Wide::from_i128(1)), None);
        assert_eq!(Wide::<2>::from_i128(i128::MIN).checked_neg(), None);
        assert_eq!(
            Wide::<2>::from_i128(-1).checked_sub(Wide::from_i128(i128::MIN)),
            Some(max)
        );
        assert_eq!(
            Wide::<2>::from_i128(0).checked_sub(Wide::from_i128(i128::MIN)),
            None
        );
        let w = Wide::<3>::from_i128(i128::MAX)
            .checked_add(Wide::from_i128(i128::MAX))
            .unwrap();
        assert_eq!(w.to_i128(), None);
        assert_eq!(
            w.checked_sub(Wide::from_i128(i128::MAX)).unwrap().to_i128(),
            Some(i128::MAX)
        );
        assert!(Wide::<2>::parse_canonical("170141183460469231731687303715884105728").is_err());
    }

    // Each as DuckDB 1.5 read it (`TRY_CAST(... AS HUGEINT)`, `duck-eval`).
    #[test]
    fn reads_integers_as_duckdb_does() {
        for (s, v) in [
            ("010", Some("10")),
            (" 7 ", Some("7")),
            ("+1", Some("1")),
            ("7.0", Some("7")),
            ("-0", Some("0")),
            ("-007.00", Some("-7")),
            (".0", Some("0")),
            ("7.9", Some("8")),
            ("1e3", Some("1000")),
            ("1_000", Some("1000")),
            ("0x10", None),
            ("", None),
            ("-", None),
            (".", None),
            ("7.", Some("7")),
            ("-7.5", Some("-8")),
            ("1e-1", Some("0")),
            ("abc", None),
            (".5", Some("1")),
        ] {
            let got = I320::parse_integer(s).unwrap().map(|w| w.to_string());
            assert_eq!(got.as_deref(), v, "{s:?}");
        }
        assert!(I320::parse_integer("1e400").is_err());
    }

    #[test]
    fn refuses_non_canonical() {
        for s in ["", "-", "-0", "007", " 7", "+1", "1e3", "7.0", "1_000"] {
            assert!(I320::parse_canonical(s).is_err(), "{s:?}");
        }
    }

    #[test]
    fn i256_edges() {
        let max = I320::parse_canonical(U256_MAX).unwrap();
        assert_eq!(max.to_i256(), None);
        let p255m1 = I320::parse_canonical(
            "57896044618658097711785492504343953926634992332820282019728792003956564819967",
        )
        .unwrap();
        assert_eq!(p255m1.to_i256().unwrap().to_string(), p255m1.to_string());
        assert_eq!(
            p255m1.checked_add(I320::from_i128(1)).unwrap().to_i256(),
            None
        );
        let mut s = I320::ZERO;
        for _ in 0..6 {
            s = s.checked_add(max).unwrap();
        }
        for _ in 0..6 {
            s = s.checked_sub(max).unwrap();
        }
        assert_eq!(s, I320::ZERO);
        assert_eq!(I320::from_i256(i256::MIN).to_i256(), Some(i256::MIN));
        assert_eq!(I320::from_i256(i256::MAX).to_i256(), Some(i256::MAX));
    }

    #[test]
    fn bytes_and_small_ops() {
        let v = I320::parse_canonical("-123456789012345678901234567890").unwrap();
        let mut b = [0u8; 40];
        v.write_le(&mut b);
        assert_eq!(I320::from_le(&b), v);
        assert_eq!(
            v.checked_mul_small(10000).unwrap().to_string(),
            "-1234567890123456789012345678900000"
        );
        assert_eq!(v.div_small(7).to_string(), "-17636684144620811271604938270");
    }
}
