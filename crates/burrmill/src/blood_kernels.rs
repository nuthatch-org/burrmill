//! An isolated columnar scan, filter and revenue kernel, with a Blood build behind
//! `--features blood-kernels`.
//!
//! The kernel is TPC-H Q6's predicate over four raw columns (Date32 ship dates, DECIMAL(15,2)
//! discount, quantity and extended price as scaled i64s) plus `sum(l_extendedprice * l_discount)`.
//! Inputs are plain slices and Arrow LSB-first validity bitmaps; the Blood entry point speaks
//! fixed-width integers and raw pointers only. With the feature off, the wrapper runs the
//! pure-Rust implementation below and no Blood toolchain is consulted. With the feature on,
//! `build.rs` compiles `crates/burrmill/blood/` to a static library and the wrapper calls it
//! through C FFI, refusing rather than falling back if the call traps or refuses.
//!
//! Arithmetic matches DuckDB 2.0.1 and burrmill: the product is DECIMAL(18,4) and refuses past
//! 10^18 - 1, the sum is an exact 128-bit total held to DECIMAL(38,4), and NULL rows are skipped.

use std::fmt;

/// Day count of 1994-01-01, the lower bound of Q6's ship date range.
pub const Q6_SHIP_MIN: i32 = 8766;
/// Day count of 1995-01-01, the exclusive upper bound.
pub const Q6_SHIP_MAX: i32 = 9131;
/// Scaled discount bounds [0.05, 0.07] as DECIMAL(15,2) i64s.
pub const Q6_DISCOUNT_MIN: i64 = 5;
pub const Q6_DISCOUNT_MAX: i64 = 7;
/// Quantity bound `l_quantity < 24.00`.
pub const Q6_QUANTITY_MAX: i64 = 2400;

/// Which implementation the build uses.
pub const KERNEL_BACKEND: &str = if cfg!(feature = "blood-kernels") {
    "blood"
} else {
    "rust"
};

const Q6_BLOCK: usize = 64;
const MAX_PRODUCT: u64 = 999_999_999_999_999_999;
const DEC38_HI: i64 = 5_421_010_862_427_522_170;
const DEC38_LO: u64 = 687_399_551_400_673_279;

#[cfg(feature = "blood-kernels")]
const OK: i32 = 0;
#[cfg(feature = "blood-kernels")]
const MUL_OVERFLOW: i32 = 2;
#[cfg(feature = "blood-kernels")]
const SUM_OVERFLOW: i32 = 3;

/// One result: the exact unscaled sum (scale 4) and the number of rows that passed the predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Q6Revenue {
    pub sum: i128,
    pub rows: u64,
}

/// Why a kernel call refused. Validation failures never reach the FFI boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KernelError {
    LengthMismatch {
        column: &'static str,
        expected: usize,
        got: usize,
    },
    ValidityTooShort {
        column: &'static str,
        rows: usize,
        need: usize,
        got: usize,
    },
    NullPointer {
        column: &'static str,
    },
    InvalidArgument,
    MultiplyOverflow,
    SumOverflow,
    BloodThreadEnter(i32),
    BloodRefused(i32),
    BloodTrap {
        code: i32,
        message: String,
    },
}

impl fmt::Display for KernelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KernelError::LengthMismatch {
                column,
                expected,
                got,
            } => write!(f, "{column} has {got} values, expected {expected}"),
            KernelError::ValidityTooShort {
                column,
                rows,
                need,
                got,
            } => write!(
                f,
                "{column} validity has {got} bytes for {rows} rows, need {need}"
            ),
            KernelError::NullPointer { column } => write!(f, "{column} pointer is null"),
            KernelError::InvalidArgument => write!(f, "kernel rejected its arguments"),
            KernelError::MultiplyOverflow => {
                write!(f, "overflow in DECIMAL(18,4) multiplication")
            }
            KernelError::SumOverflow => write!(f, "overflow in DECIMAL(38,4) sum"),
            KernelError::BloodThreadEnter(code) => {
                write!(f, "blood_thread_enter failed with {code}")
            }
            KernelError::BloodRefused(code) => write!(f, "Blood kernel returned status {code}"),
            KernelError::BloodTrap { code, message } => {
                if message.is_empty() {
                    write!(f, "Blood kernel trapped with code {code}")
                } else {
                    write!(f, "Blood kernel trapped with code {code}: {message}")
                }
            }
        }
    }
}

impl std::error::Error for KernelError {}

/// The four raw columns. Validities are Arrow LSB-first bitmaps where bit `i` is 1 for a valid
/// row; `None` means no nulls. Values are DECIMAL(15,2) scaled i64s except ship dates, which are
/// Date32 days.
#[derive(Clone, Copy, Debug)]
pub struct Q6Columns<'a> {
    pub ship_dates: &'a [i32],
    pub ship_valid: Option<&'a [u8]>,
    pub discounts: &'a [i64],
    pub discount_valid: Option<&'a [u8]>,
    pub quantities: &'a [i64],
    pub quantity_valid: Option<&'a [u8]>,
    pub prices: &'a [i64],
    pub price_valid: Option<&'a [u8]>,
}

fn need_validity_bytes(rows: usize) -> usize {
    rows.div_ceil(8)
}

fn check_columns(cols: &Q6Columns<'_>) -> Result<usize, KernelError> {
    let n = cols.ship_dates.len();
    for (column, got) in [
        ("discounts", cols.discounts.len()),
        ("quantities", cols.quantities.len()),
        ("prices", cols.prices.len()),
    ] {
        if got != n {
            return Err(KernelError::LengthMismatch {
                column,
                expected: n,
                got,
            });
        }
    }
    let need = need_validity_bytes(n);
    for (column, bitmap) in [
        ("ship_valid", cols.ship_valid),
        ("discount_valid", cols.discount_valid),
        ("quantity_valid", cols.quantity_valid),
        ("price_valid", cols.price_valid),
    ] {
        if let Some(bytes) = bitmap {
            if bytes.len() < need {
                return Err(KernelError::ValidityTooShort {
                    column,
                    rows: n,
                    need,
                    got: bytes.len(),
                });
            }
        }
    }
    Ok(n)
}

/// Raw pointers for the FFI validation path. Every pointer is paired with its element count.
#[derive(Clone, Copy)]
struct RawColumns {
    ship_dates: (*const i32, usize),
    ship_valid: (*const u8, usize),
    discounts: (*const i64, usize),
    discount_valid: (*const u8, usize),
    quantities: (*const i64, usize),
    quantity_valid: (*const u8, usize),
    prices: (*const i64, usize),
    price_valid: (*const u8, usize),
}

/// Validates lengths and null pointers before any dereference or FFI call.
///
/// SAFETY: callers of the functions that call this must ensure non-null pointers name readable
/// memory for their stated lengths.
fn check_raw(raw: &RawColumns, out: *mut i64, out_len: usize) -> Result<usize, KernelError> {
    let n = raw.ship_dates.1;
    for (column, got) in [
        ("discounts", raw.discounts.1),
        ("quantities", raw.quantities.1),
        ("prices", raw.prices.1),
    ] {
        if got != n {
            return Err(KernelError::LengthMismatch {
                column,
                expected: n,
                got,
            });
        }
    }
    let need = need_validity_bytes(n);
    for (column, ptr, len) in [
        ("ship_valid", raw.ship_valid.0, raw.ship_valid.1),
        ("discount_valid", raw.discount_valid.0, raw.discount_valid.1),
        (
            "quantity_valid",
            raw.quantity_valid.0,
            raw.quantity_valid.1,
        ),
        ("price_valid", raw.price_valid.0, raw.price_valid.1),
    ] {
        if len != 0 {
            if ptr.is_null() {
                return Err(KernelError::NullPointer { column });
            }
            if len < need {
                return Err(KernelError::ValidityTooShort {
                    column,
                    rows: n,
                    need,
                    got: len,
                });
            }
        }
    }
    if n != 0 {
        for (column, ptr) in [
            ("ship_dates", raw.ship_dates.0.cast::<u8>()),
            ("discounts", raw.discounts.0.cast::<u8>()),
            ("quantities", raw.quantities.0.cast::<u8>()),
            ("prices", raw.prices.0.cast::<u8>()),
        ] {
            if ptr.is_null() {
                return Err(KernelError::NullPointer { column });
            }
        }
    }
    if out.is_null() {
        return Err(KernelError::NullPointer { column: "out" });
    }
    if out_len < 3 {
        return Err(KernelError::InvalidArgument);
    }
    Ok(n)
}

/// Runs the Q6 kernel on raw columns. The safe wrapper [`q6_revenue`] is what callers should use;
/// this exists so the validation path can be exercised with null and mismatched pointers.
///
/// # Safety
/// Every non-null pointer must be valid for reads (or writes, for `out`) over its stated length
/// for the duration of this call, and `out` must be valid for writes of `out_len` i64s.
unsafe fn q6_revenue_raw(
    raw: &RawColumns,
    out: *mut i64,
    out_len: usize,
) -> Result<Q6Revenue, KernelError> {
    let n = check_raw(raw, out, out_len)?;
    #[cfg(not(feature = "blood-kernels"))]
    {
        // SAFETY: check_raw ensured non-null pointers when n > 0 and the caller guaranteed they
        // are readable for their lengths; zero-length inputs become empty slices.
        let ship = if n == 0 {
            &[][..]
        } else {
            unsafe { std::slice::from_raw_parts(raw.ship_dates.0, n) }
        };
        // SAFETY: as above for the discount values.
        let disc = if n == 0 {
            &[][..]
        } else {
            unsafe { std::slice::from_raw_parts(raw.discounts.0, n) }
        };
        // SAFETY: as above for the quantity values.
        let qty = if n == 0 {
            &[][..]
        } else {
            unsafe { std::slice::from_raw_parts(raw.quantities.0, n) }
        };
        // SAFETY: as above for the price values.
        let price = if n == 0 {
            &[][..]
        } else {
            unsafe { std::slice::from_raw_parts(raw.prices.0, n) }
        };
        // SAFETY: check_raw ensured a non-empty validity pointer is non-null for its length and
        // the caller guaranteed it is readable.
        let bitmap = |ptr: *const u8, len: usize| -> Option<&[u8]> {
            if len == 0 {
                None
            } else {
                Some(unsafe { std::slice::from_raw_parts(ptr, len) })
            }
        };
        let cols = Q6Columns {
            ship_dates: ship,
            ship_valid: bitmap(raw.ship_valid.0, raw.ship_valid.1),
            discounts: disc,
            discount_valid: bitmap(raw.discount_valid.0, raw.discount_valid.1),
            quantities: qty,
            quantity_valid: bitmap(raw.quantity_valid.0, raw.quantity_valid.1),
            prices: price,
            price_valid: bitmap(raw.price_valid.0, raw.price_valid.1),
        };
        q6_revenue_reference(&cols)
    }
    #[cfg(feature = "blood-kernels")]
    {
        use std::ffi::CStr;

        let enter = sys::thread_enter_status();
        if enter != 0 {
            return Err(KernelError::BloodThreadEnter(enter));
        }
        let mut out_buf = [0i64; 3];
        // SAFETY: raw was validated above: non-null length pointers are readable for the stated
        // lengths, empty slices are passed as (NULL, 0), and out_buf is a live local of len 3.
        let status = unsafe {
            sys::burrmill_blood_q6_revenue(
                raw.ship_dates.0,
                raw.ship_dates.1,
                raw.ship_valid.0,
                raw.ship_valid.1,
                raw.discounts.0,
                raw.discounts.1,
                raw.discount_valid.0,
                raw.discount_valid.1,
                raw.quantities.0,
                raw.quantities.1,
                raw.quantity_valid.0,
                raw.quantity_valid.1,
                raw.prices.0,
                raw.prices.1,
                raw.price_valid.0,
                raw.price_valid.1,
                n as u64,
                out_buf.as_mut_ptr(),
                out_buf.len(),
            )
        };
        // SAFETY: reads this thread's trap record set by the call above; no Blood call intervenes.
        let trap = unsafe { sys::blood_last_trap_code() };
        if trap != 0 {
            // SAFETY: the runtime's message pointer is valid until the next Blood call on this
            // thread and null when there is no message; checked before reading.
            let message = unsafe {
                let p = sys::blood_last_trap_msg();
                if p.is_null() {
                    String::new()
                } else {
                    CStr::from_ptr(p).to_string_lossy().into_owned()
                }
            };
            return Err(KernelError::BloodTrap {
                code: trap,
                message,
            });
        }
        match status {
            OK => Ok(Q6Revenue {
                sum: ((out_buf[1] as i128) << 64) | out_buf[0] as u64 as i128,
                rows: out_buf[2] as u64,
            }),
            MUL_OVERFLOW => Err(KernelError::MultiplyOverflow),
            SUM_OVERFLOW => Err(KernelError::SumOverflow),
            1 => Err(KernelError::InvalidArgument),
            other => Err(KernelError::BloodRefused(other)),
        }
    }
}

/// Safe entry point. Validates lengths and bitmaps, then calls the Blood kernel when the feature
/// is on or the pure-Rust implementation when it is off.
pub fn q6_revenue(cols: &Q6Columns<'_>) -> Result<Q6Revenue, KernelError> {
    let n = check_columns(cols)?;
    fn ptr_or_null<T>(ptr: *const T, len: usize) -> *const T {
        if len == 0 { std::ptr::null() } else { ptr }
    }
    let valid_part = |b: Option<&[u8]>| match b {
        Some(b) => (ptr_or_null(b.as_ptr(), b.len()), b.len()),
        None => (std::ptr::null(), 0),
    };
    let raw = RawColumns {
        ship_dates: (ptr_or_null(cols.ship_dates.as_ptr(), n), n),
        ship_valid: valid_part(cols.ship_valid),
        discounts: (ptr_or_null(cols.discounts.as_ptr(), n), n),
        discount_valid: valid_part(cols.discount_valid),
        quantities: (ptr_or_null(cols.quantities.as_ptr(), n), n),
        quantity_valid: valid_part(cols.quantity_valid),
        prices: (ptr_or_null(cols.prices.as_ptr(), n), n),
        price_valid: valid_part(cols.price_valid),
    };
    let mut out = [0i64; 3];
    // SAFETY: raw was built from borrowed slices and bitmaps that outlive the call, with null
    // pointers only where the length is zero, and out points to a live three-element array.
    unsafe { q6_revenue_raw(&raw, out.as_mut_ptr(), out.len()) }
}

/// The pure-Rust implementation of the kernel, always available so tests and benchmarks can
/// compare it with the Blood build.
pub fn q6_revenue_reference(cols: &Q6Columns<'_>) -> Result<Q6Revenue, KernelError> {
    let n = check_columns(cols)?;
    let mut total = Sum::default();
    let no_nulls = cols.ship_valid.is_none()
        && cols.discount_valid.is_none()
        && cols.quantity_valid.is_none()
        && cols.price_valid.is_none();
    let mut done = 0usize;
    if no_nulls {
        let blocks = n / Q6_BLOCK;
        for b in 0..blocks {
            let at = b * Q6_BLOCK;
            let part = q6_block(cols, at);
            if part.wild {
                q6_rows(cols, at, at + Q6_BLOCK, &mut total)?;
            } else {
                total.add_block(part.sum, part.n)?;
            }
        }
        done = blocks * Q6_BLOCK;
    }
    q6_rows(cols, done, n, &mut total)?;
    Ok(Q6Revenue {
        sum: total.to_i128(),
        rows: total.n,
    })
}

#[derive(Default, Clone, Copy)]
struct Sum {
    lo: u64,
    hi: i64,
    n: u64,
}

impl Sum {
    fn to_i128(self) -> i128 {
        ((self.hi as i128) << 64) | (self.lo as i128)
    }

    fn add_checked(&mut self, x: i64) -> Result<(), KernelError> {
        let ux = x as u64;
        let lo = self.lo.wrapping_add(ux);
        let carry = u64::from(lo < ux);
        let ext = if x < 0 { -1i64 } else { 0 };
        let delta = carry as i64 + ext;
        let hi = self.hi;
        if delta == 1 && hi == i64::MAX {
            return Err(KernelError::SumOverflow);
        }
        if delta == -1 && hi == i64::MIN {
            return Err(KernelError::SumOverflow);
        }
        let nhi = hi.wrapping_add(delta);
        if nhi > DEC38_HI
            || nhi < -DEC38_HI
            || (nhi == DEC38_HI && lo > DEC38_LO)
        {
            return Err(KernelError::SumOverflow);
        }
        self.lo = lo;
        self.hi = nhi;
        self.n += 1;
        Ok(())
    }

    fn add_block(&mut self, x: i64, n: u64) -> Result<(), KernelError> {
        self.add_checked(x)?;
        self.n = self.n.wrapping_add(n).wrapping_sub(1);
        Ok(())
    }
}

fn mul_checked(a: i64, b: i64) -> Result<i64, KernelError> {
    let ma = a.unsigned_abs();
    let mb = b.unsigned_abs();
    if (ma >= 1_000_000_000 || mb >= 1_000_000_000)
        && mb != 0
        && ma > MAX_PRODUCT / mb
    {
        return Err(KernelError::MultiplyOverflow);
    }
    Ok(a.wrapping_mul(b))
}

#[inline]
fn valid(bitmap: Option<&[u8]>, i: usize) -> bool {
    match bitmap {
        None => true,
        Some(bytes) => (bytes[i >> 3] >> (i & 7)) & 1 != 0,
    }
}

struct Part {
    sum: i64,
    n: u64,
    wild: bool,
}

#[inline]
fn q6_block(cols: &Q6Columns<'_>, from: usize) -> Part {
    let mut sum = 0i64;
    let mut n = 0u64;
    let mut wild = false;
    for i in 0..Q6_BLOCK {
        let at = from + i;
        let s = cols.ship_dates[at];
        let dc = cols.discounts[at] as u64;
        let q = cols.quantities[at];
        let x = cols.prices[at] as u64;
        let a = u64::from(s >= Q6_SHIP_MIN);
        let b = u64::from(s < Q6_SHIP_MAX);
        let c = u64::from(dc.wrapping_sub(5) <= 2);
        let e = u64::from(q < Q6_QUANTITY_MAX);
        let sel = a & b & c & e;
        let big = u64::from(x.wrapping_add(1 << 40) > (1 << 41));
        let mask = 0u64.wrapping_sub(sel);
        sum = sum.wrapping_add((x.wrapping_mul(dc) & mask) as i64);
        n += sel;
        wild |= (big & sel) != 0;
    }
    Part { sum, n, wild }
}

fn q6_rows(
    cols: &Q6Columns<'_>,
    from: usize,
    to: usize,
    total: &mut Sum,
) -> Result<(), KernelError> {
    for i in from..to {
        if !valid(cols.ship_valid, i)
            || !valid(cols.discount_valid, i)
            || !valid(cols.quantity_valid, i)
        {
            continue;
        }
        let s = cols.ship_dates[i];
        let dc = cols.discounts[i];
        if s >= Q6_SHIP_MIN
            && s < Q6_SHIP_MAX
            && dc >= Q6_DISCOUNT_MIN
            && dc <= Q6_DISCOUNT_MAX
            && cols.quantities[i] < Q6_QUANTITY_MAX
            && valid(cols.price_valid, i)
        {
            let prod = mul_checked(cols.prices[i], dc)?;
            total.add_checked(prod)?;
        }
    }
    Ok(())
}

#[cfg(feature = "blood-kernels")]
mod sys {
    unsafe extern "C" {
        pub fn burrmill_blood_q6_revenue(
            ship: *const i32,
            ship_len: usize,
            ship_v: *const u8,
            ship_v_len: usize,
            disc: *const i64,
            disc_len: usize,
            disc_v: *const u8,
            disc_v_len: usize,
            qty: *const i64,
            qty_len: usize,
            qty_v: *const u8,
            qty_v_len: usize,
            price: *const i64,
            price_len: usize,
            price_v: *const u8,
            price_v_len: usize,
            rows: u64,
            out: *mut i64,
            out_len: usize,
        ) -> i32;
        pub fn blood_thread_enter() -> i32;
        pub fn blood_thread_leave();
        pub fn blood_last_trap_code() -> i32;
        pub fn blood_last_trap_msg() -> *const std::ffi::c_char;
    }

    struct BloodThread {
        enter: i32,
    }

    impl BloodThread {
        fn new() -> Self {
            // SAFETY: registers the calling thread with the Blood runtime; paired with
            // blood_thread_leave in Drop when registration succeeded.
            let enter = unsafe { blood_thread_enter() };
            Self { enter }
        }
    }

    impl Drop for BloodThread {
        fn drop(&mut self) {
            if self.enter == 0 {
                // SAFETY: this thread entered the runtime above and leaves only once, here.
                unsafe { blood_thread_leave() };
            }
        }
    }

    thread_local! {
        static BLOOD_THREAD: BloodThread = BloodThread::new();
    }

    pub(super) fn thread_enter_status() -> i32 {
        BLOOD_THREAD.with(|t| t.enter)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cols<'a>(
        ship: &'a [i32],
        disc: &'a [i64],
        qty: &'a [i64],
        price: &'a [i64],
    ) -> Q6Columns<'a> {
        Q6Columns {
            ship_dates: ship,
            ship_valid: None,
            discounts: disc,
            discount_valid: None,
            quantities: qty,
            quantity_valid: None,
            prices: price,
            price_valid: None,
        }
    }

    #[test]
    fn empty_input_sums_to_zero_rows() {
        let c = cols(&[], &[], &[], &[]);
        let got = q6_revenue(&c).expect("empty input");
        assert_eq!(got, Q6Revenue { sum: 0, rows: 0 });
    }

    #[test]
    fn single_matching_and_non_matching_row() {
        let hit = cols(&[8766], &[5], &[2399], &[12345]);
        assert_eq!(
            q6_revenue(&hit).unwrap(),
            Q6Revenue {
                sum: 12345 * 5,
                rows: 1
            }
        );
        let miss = cols(&[8765], &[5], &[2399], &[12345]);
        assert_eq!(
            q6_revenue(&miss).unwrap(),
            Q6Revenue { sum: 0, rows: 0 }
        );
    }

    #[test]
    fn predicate_bounds_are_inclusive_or_exclusive_as_sql_says() {
        let ship = [8765, 8766, 9130, 9131];
        let disc = [5, 5, 5, 5];
        let qty = [1, 1, 1, 1];
        let price = [100, 100, 100, 100];
        let got = q6_revenue(&cols(&ship, &disc, &qty, &price)).unwrap();
        assert_eq!(got.rows, 2);
        assert_eq!(got.sum, 100 * 5 * 2);

        let ship = [8766; 4];
        let disc = [4, 5, 7, 8];
        let qty = [1; 4];
        let price = [100; 4];
        let got = q6_revenue(&cols(&ship, &disc, &qty, &price)).unwrap();
        assert_eq!(got.rows, 2);
        assert_eq!(got.sum, 100 * (5 + 7));

        let ship = [8766; 3];
        let disc = [5; 3];
        let qty = [2399, 2400, -1];
        let price = [100; 3];
        let got = q6_revenue(&cols(&ship, &disc, &qty, &price)).unwrap();
        assert_eq!(got.rows, 2);
        assert_eq!(got.sum, 100 * 5 * 2);
    }

    #[test]
    fn block_boundaries_and_tails_agree_with_row_path() {
        for n in [0usize, 1, 2, 63, 64, 65, 127, 128, 129, 191, 192, 193] {
            let ship = vec![8766i32; n];
            let disc = vec![6i64; n];
            let qty = vec![1i64; n];
            let price: Vec<i64> = (0..n).map(|i| 100 + i as i64).collect();
            let got = q6_revenue(&cols(&ship, &disc, &qty, &price)).unwrap();
            assert_eq!(got.rows, n as u64);
            let expected: i128 = price.iter().map(|&p| i128::from(p) * 6).sum();
            assert_eq!(got.sum, expected);
            assert_eq!(got, q6_revenue_reference(&cols(&ship, &disc, &qty, &price)).unwrap());
        }
    }

    #[test]
    fn validity_bitmaps_select_rows_and_handle_all_null_and_partial_bytes() {
        let n = 130;
        let ship = vec![8766i32; n];
        let disc = vec![6i64; n];
        let qty = vec![1i64; n];
        let price: Vec<i64> = (0..n).map(|i| 1000 + i as i64).collect();
        let mut valid_bytes = vec![0u8; n.div_ceil(8)];
        let mut expected = 0i128;
        for i in (3..n).step_by(5) {
            valid_bytes[i >> 3] |= 1 << (i & 7);
            expected += i128::from(price[i]) * 6;
        }
        let c = Q6Columns {
            ship_dates: &ship,
            ship_valid: Some(&valid_bytes),
            discounts: &disc,
            discount_valid: Some(&valid_bytes),
            quantities: &qty,
            quantity_valid: Some(&valid_bytes),
            prices: &price,
            price_valid: Some(&valid_bytes),
        };
        let got = q6_revenue(&c).unwrap();
        assert_eq!(got.sum, expected);
        assert_eq!(got, q6_revenue_reference(&c).unwrap());

        let all_null = vec![0u8; n.div_ceil(8)];
        let c = Q6Columns {
            ship_valid: Some(&all_null),
            price_valid: Some(&all_null),
            ..c
        };
        assert_eq!(
            q6_revenue(&c).unwrap(),
            Q6Revenue { sum: 0, rows: 0 }
        );

        let mut tail_only = vec![0u8; 129 / 8 + 1];
        tail_only[129 >> 3] |= 1 << (129 & 7);
        let mut c = cols(&ship, &disc, &qty, &price);
        c.price_valid = Some(&tail_only);
        let got = q6_revenue(&c).unwrap();
        assert_eq!(got.rows, 1);
        assert_eq!(got.sum, i128::from(price[129]) * 6);
    }

    #[test]
    fn price_validity_is_checked_after_the_predicate() {
        let ship = [8765, 8766];
        let disc = [6, 6];
        let qty = [1, 1];
        let price = [i64::MAX, i64::MAX];
        let valid = [0b01u8];
        let c = Q6Columns {
            ship_dates: &ship,
            ship_valid: None,
            discounts: &disc,
            discount_valid: None,
            quantities: &qty,
            quantity_valid: None,
            prices: &price,
            price_valid: Some(&valid),
        };
        assert_eq!(
            q6_revenue(&c).unwrap(),
            Q6Revenue { sum: 0, rows: 0 }
        );
    }

    #[test]
    fn product_overflow_refuses_but_unselected_extremes_do_not() {
        let max = MAX_PRODUCT as i64;
        let ship = [8766];
        let miss_ship = [8765];
        let disc = [7];
        let zero_disc = [0];
        let qty = [1];
        let p_max = [max];
        let p_neg_max = [-max];
        let p_min = [i64::MIN];
        let c = cols(&ship, &disc, &qty, &p_max);
        assert_eq!(q6_revenue(&c), Err(KernelError::MultiplyOverflow));
        let c = cols(&ship, &disc, &qty, &p_neg_max);
        assert_eq!(q6_revenue(&c), Err(KernelError::MultiplyOverflow));
        let c = cols(&miss_ship, &disc, &qty, &p_max);
        assert_eq!(
            q6_revenue(&c).unwrap(),
            Q6Revenue { sum: 0, rows: 0 }
        );
        let c = cols(&ship, &disc, &qty, &p_min);
        assert_eq!(q6_revenue(&c), Err(KernelError::MultiplyOverflow));
        let c = cols(&ship, &zero_disc, &qty, &p_min);
        assert_eq!(
            q6_revenue(&c).unwrap(),
            Q6Revenue { sum: 0, rows: 0 }
        );
    }

    #[test]
    fn wild_price_block_falls_back_to_checked_rows() {
        for n in [64usize, 65, 128] {
            let ship = vec![8766i32; n];
            let disc = vec![6i64; n];
            let qty = vec![1i64; n];
            let mut price = vec![100i64; n];
            let wild = (1i64 << 40) + 1;
            price[n - 1] = wild;
            let c = cols(&ship, &disc, &qty, &price);
            let got = q6_revenue(&c).unwrap();
            assert_eq!(got.rows, n as u64);
            assert_eq!(
                got,
                q6_revenue_reference(&c).unwrap(),
                "wild price block at n={n}"
            );
            assert_eq!(
                got.sum,
                i128::from(100) * 6 * (n as i128 - 1) + i128::from(wild) * 6
            );
            price[n - 1] = i64::MAX;
            let c = cols(&ship, &disc, &qty, &price);
            assert_eq!(q6_revenue(&c), Err(KernelError::MultiplyOverflow));
        }
    }

    #[test]
    fn negative_and_boundary_prices_match_reference() {
        let prices = [
            0,
            1,
            -1,
            2i64.pow(40),
            -(1i64 << 40),
            (1i64 << 40) + 1,
            -(1i64 << 40) - 1,
            999_999_999,
            -999_999_999,
            1_000_000_000,
            -1_000_000_000,
            i64::MAX,
            i64::MIN,
        ];
        let n = prices.len();
        let ship = vec![8766i32; n];
        let disc = vec![6i64; n];
        let qty = vec![1i64; n];
        let c = cols(&ship, &disc, &qty, &prices);
        let got = q6_revenue(&c);
        let want = q6_revenue_reference(&c);
        assert_eq!(got, want);
    }

    #[test]
    fn validation_rejects_mismatched_lengths_and_short_bitmaps() {
        let c = Q6Columns {
            ship_dates: &[1, 2],
            ship_valid: None,
            discounts: &[1],
            discount_valid: None,
            quantities: &[1, 2],
            quantity_valid: None,
            prices: &[1, 2],
            price_valid: None,
        };
        assert!(matches!(
            q6_revenue(&c),
            Err(KernelError::LengthMismatch {
                column: "discounts",
                expected: 2,
                got: 1
            })
        ));
        let c = Q6Columns {
            ship_dates: &[1; 9],
            ship_valid: Some(&[0u8; 1]),
            discounts: &[1; 9],
            discount_valid: None,
            quantities: &[1; 9],
            quantity_valid: None,
            prices: &[1; 9],
            price_valid: None,
        };
        assert!(matches!(
            q6_revenue(&c),
            Err(KernelError::ValidityTooShort {
                column: "ship_valid",
                rows: 9,
                need: 2,
                got: 1
            })
        ));
    }

    #[test]
    fn raw_validation_rejects_null_pointers_before_dereference() {
        let raw = RawColumns {
            ship_dates: (std::ptr::null(), 1),
            ship_valid: (std::ptr::null(), 0),
            discounts: (std::ptr::dangling(), 1),
            discount_valid: (std::ptr::null(), 0),
            quantities: (std::ptr::dangling(), 1),
            quantity_valid: (std::ptr::null(), 0),
            prices: (std::ptr::dangling(), 1),
            price_valid: (std::ptr::null(), 0),
        };
        let mut out = [0i64; 3];
        // SAFETY: all non-null pointers are dangling but never dereferenced because ship_dates is
        // null and validation refuses before any read.
        let got = unsafe { q6_revenue_raw(&raw, out.as_mut_ptr(), out.len()) };
        assert_eq!(
            got,
            Err(KernelError::NullPointer {
                column: "ship_dates"
            })
        );
        let raw = RawColumns {
            ship_dates: (std::ptr::dangling(), 1),
            ship_valid: (std::ptr::null(), 1),
            discounts: (std::ptr::dangling(), 1),
            discount_valid: (std::ptr::null(), 0),
            quantities: (std::ptr::dangling(), 1),
            quantity_valid: (std::ptr::null(), 0),
            prices: (std::ptr::dangling(), 1),
            price_valid: (std::ptr::null(), 0),
        };
        // SAFETY: the validation refuses the null validity pointer before any dereference.
        let got = unsafe { q6_revenue_raw(&raw, out.as_mut_ptr(), out.len()) };
        assert_eq!(
            got,
            Err(KernelError::NullPointer {
                column: "ship_valid"
            })
        );
        let raw = RawColumns {
            ship_dates: (std::ptr::dangling(), 0),
            ship_valid: (std::ptr::null(), 0),
            discounts: (std::ptr::dangling(), 0),
            discount_valid: (std::ptr::null(), 0),
            quantities: (std::ptr::dangling(), 0),
            quantity_valid: (std::ptr::null(), 0),
            prices: (std::ptr::dangling(), 0),
            price_valid: (std::ptr::null(), 0),
        };
        // SAFETY: zero rows means no pointer is dereferenced; a null out pointer is refused.
        let got = unsafe { q6_revenue_raw(&raw, std::ptr::null_mut(), 3) };
        assert_eq!(
            got,
            Err(KernelError::NullPointer { column: "out" })
        );
    }

    #[test]
    fn concurrent_calls_are_independent() {
        let handles: Vec<_> = (0..8)
            .map(|t| {
                std::thread::spawn(move || {
                    let n = 1000;
                    let ship = vec![8766i32; n];
                    let disc = vec![6i64; n];
                    let qty = vec![1i64; n];
                    let price = vec![100 + t as i64; n];
                    let c = cols(&ship, &disc, &qty, &price);
                    let got = q6_revenue(&c).unwrap();
                    assert_eq!(got.rows, n as u64);
                    assert_eq!(got.sum, i128::from(100 + t as i64) * 6 * n as i128);
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn sum_refuses_past_decimal_38() {
        let mut s = Sum::default();
        s.hi = DEC38_HI;
        s.lo = DEC38_LO;
        assert_eq!(s.add_checked(1), Err(KernelError::SumOverflow));
        let mut s = Sum::default();
        s.hi = -DEC38_HI - 1;
        assert_eq!(s.add_checked(0), Err(KernelError::SumOverflow));
        let mut s = Sum::default();
        s.hi = i64::MAX;
        s.lo = u64::MAX;
        assert_eq!(s.add_checked(1), Err(KernelError::SumOverflow));
    }
}
