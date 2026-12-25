//! Permanent tests for the Q6 columnar kernel and its safe FFI wrapper. The same tests run with
//! `--features blood-kernels` off (pure-Rust path) and on (Blood static library through C FFI).

use burrmill::blood_kernels::{
    q6_revenue, q6_revenue_reference, KernelError, Q6Columns, Q6Revenue, KERNEL_BACKEND,
    Q6_DISCOUNT_MAX, Q6_DISCOUNT_MIN, Q6_QUANTITY_MAX, Q6_SHIP_MAX, Q6_SHIP_MIN,
};

#[derive(Default, Clone)]
struct Builder {
    ship: Vec<i32>,
    ship_valid: Vec<u8>,
    disc: Vec<i64>,
    disc_valid: Vec<u8>,
    qty: Vec<i64>,
    qty_valid: Vec<u8>,
    price: Vec<i64>,
    price_valid: Vec<u8>,
    any_valid: bool,
}

impl Builder {
    fn push(
        &mut self,
        i: usize,
        ship: Option<i32>,
        disc: Option<i64>,
        qty: Option<i64>,
        price: Option<i64>,
        valid: bool,
    ) {
        let set = |idx: usize, ok: bool, bytes: &mut Vec<u8>| {
            if ok {
                bytes[idx >> 3] |= 1 << (idx & 7);
            }
        };
        let byte_len = (i >> 3) + 1;
        for b in [
            &mut self.ship_valid,
            &mut self.disc_valid,
            &mut self.qty_valid,
            &mut self.price_valid,
        ] {
            b.resize(byte_len, 0);
        }
        self.ship.push(ship.unwrap_or(0));
        self.disc.push(disc.unwrap_or(0));
        self.qty.push(qty.unwrap_or(0));
        self.price.push(price.unwrap_or(0));
        set(i, valid && ship.is_some(), &mut self.ship_valid);
        set(i, valid && disc.is_some(), &mut self.disc_valid);
        set(i, valid && qty.is_some(), &mut self.qty_valid);
        set(i, valid && price.is_some(), &mut self.price_valid);
        self.any_valid = true;
    }

    fn columns(&self) -> Q6Columns<'_> {
        fn opt(any: bool, v: &[u8]) -> Option<&[u8]> {
            if any { Some(v) } else { None }
        }
        let any = self.any_valid;
        Q6Columns {
            ship_dates: &self.ship,
            ship_valid: opt(any, &self.ship_valid),
            discounts: &self.disc,
            discount_valid: opt(any, &self.disc_valid),
            quantities: &self.qty,
            quantity_valid: opt(any, &self.qty_valid),
            prices: &self.price,
            price_valid: opt(any, &self.price_valid),
        }
    }
}

fn plain<'a>(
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

/// Straightforward row-at-a-time oracle with checked arithmetic, independent of the block path.
fn oracle(c: &Q6Columns<'_>) -> Result<Q6Revenue, KernelError> {
    let valid = |b: Option<&[u8]>, i: usize| match b {
        None => true,
        Some(bytes) => (bytes[i >> 3] >> (i & 7)) & 1 != 0,
    };
    let mut sum = 0i128;
    let mut rows = 0u64;
    for i in 0..c.ship_dates.len() {
        if !valid(c.ship_valid, i)
            || !valid(c.discount_valid, i)
            || !valid(c.quantity_valid, i)
        {
            continue;
        }
        let s = c.ship_dates[i];
        let d = c.discounts[i];
        if s >= Q6_SHIP_MIN
            && s < Q6_SHIP_MAX
            && d >= Q6_DISCOUNT_MIN
            && d <= Q6_DISCOUNT_MAX
            && c.quantities[i] < Q6_QUANTITY_MAX
            && valid(c.price_valid, i)
        {
            let p = c.prices[i];
            let ma = p.unsigned_abs();
            let mb = d.unsigned_abs();
            if (ma >= 1_000_000_000 || mb >= 1_000_000_000)
                && mb != 0
                && ma > 999_999_999_999_999_999 / mb
            {
                return Err(KernelError::MultiplyOverflow);
            }
            let prod = i128::from(p.wrapping_mul(d));
            sum = sum.checked_add(prod).ok_or(KernelError::SumOverflow)?;
            if sum.abs() > 99_999_999_999_999_999_999_999_999_999_999_999_999 {
                return Err(KernelError::SumOverflow);
            }
            rows += 1;
        }
    }
    Ok(Q6Revenue { sum, rows })
}

fn check_against_oracle(c: &Q6Columns<'_>) -> Result<Q6Revenue, KernelError> {
    let got = q6_revenue(c);
    let want = oracle(c);
    assert_eq!(
        got, want,
        "kernel ({KERNEL_BACKEND}) differs from row-by-row oracle"
    );
    assert_eq!(
        q6_revenue_reference(c),
        want,
        "pure-Rust reference differs from row-by-row oracle"
    );
    got
}

#[test]
fn backend_name_matches_build_feature() {
    if cfg!(feature = "blood-kernels") {
        assert_eq!(KERNEL_BACKEND, "blood");
    } else {
        assert_eq!(KERNEL_BACKEND, "rust");
    }
}

#[test]
fn empty_and_single_row_inputs() {
    let c = plain(&[], &[], &[], &[]);
    assert_eq!(check_against_oracle(&c), Ok(Q6Revenue { sum: 0, rows: 0 }));
    let c = plain(&[8766], &[6], &[1], &[100]);
    assert_eq!(check_against_oracle(&c), Ok(Q6Revenue { sum: 600, rows: 1 }));
    let c = plain(&[9131], &[6], &[1], &[100]);
    assert_eq!(check_against_oracle(&c), Ok(Q6Revenue { sum: 0, rows: 0 }));
}

#[test]
fn nulls_and_all_null_columns() {
    let n = 70;
    let mut b = Builder::default();
    for i in 0..n {
        let ship = Some(if i % 4 == 0 { 8766 } else { 8765 });
        let disc = Some(6);
        let qty = Some(1);
        let price = Some(100 + i as i64);
        let valid = i % 3 != 0;
        b.push(
            i,
            ship,
            disc,
            qty,
            price,
            valid,
        );
    }
    check_against_oracle(&b.columns()).unwrap();

    // Each column all NULL, one at a time.
    for which in 0..4 {
        let mut b = Builder::default();
        for i in 0..n {
            b.push(
                i,
                if which == 0 { None } else { Some(8766) },
                if which == 1 { None } else { Some(6) },
                if which == 2 { None } else { Some(1) },
                if which == 3 { None } else { Some(100) },
                true,
            );
        }
        assert_eq!(
            check_against_oracle(&b.columns()),
            Ok(Q6Revenue { sum: 0, rows: 0 }),
            "column {which} all null"
        );
    }

    // All validity bitmaps zero.
    let mut b = Builder::default();
    for i in 0..n {
        b.push(i, Some(8766), Some(6), Some(1), Some(100), false);
    }
    assert_eq!(
        check_against_oracle(&b.columns()),
        Ok(Q6Revenue { sum: 0, rows: 0 })
    );
}

#[test]
fn skewed_inputs() {
    let n = 10_000;
    let ship = vec![8766i32; n];
    let disc = vec![7i64; n];
    let qty = vec![0i64; n];
    let price = vec![123_456_789i64; n];
    let c = plain(&ship, &disc, &qty, &price);
    let got = check_against_oracle(&c).unwrap();
    assert_eq!(got.rows, n as u64);
    assert_eq!(got.sum, i128::from(123_456_789i64) * 7 * n as i128);

    // One matching row in an otherwise non-matching 4096-row input.
    let mut ship = vec![8765i32; 4096];
    ship[4095] = 9129;
    let disc = vec![6i64; 4096];
    let qty = vec![2_399i64; 4096];
    let price = vec![99i64; 4096];
    let got = check_against_oracle(&plain(&ship, &disc, &qty, &price)).unwrap();
    assert_eq!(got, Q6Revenue { sum: 594, rows: 1 });
}

#[test]
fn numeric_boundaries_and_overflow_refusal() {
    // Largest products that fit DECIMAL(18,4) and the first magnitudes that do not.
    let ok_price = 999_999_999_999_999_999i64 / 7;
    let ship = [8766];
    let miss_ship = [8765];
    let disc = [7];
    let zero_disc = [0];
    let qty = [1];
    let p_ok = [ok_price];
    let c = plain(&ship, &disc, &qty, &p_ok);
    assert_eq!(
        check_against_oracle(&c),
        Ok(Q6Revenue {
            sum: i128::from(ok_price) * 7,
            rows: 1
        })
    );
    for bad in [ok_price + 1, i64::MAX, i64::MIN] {
        let p_bad = [bad];
        let c = plain(&ship, &disc, &qty, &p_bad);
        assert_eq!(
            check_against_oracle(&c),
            Err(KernelError::MultiplyOverflow),
            "price {bad}"
        );
    }
    // i64 extremes on rows the predicate drops and with a zero discount.
    let p_min = [i64::MIN];
    let c = plain(&miss_ship, &disc, &qty, &p_min);
    assert_eq!(check_against_oracle(&c), Ok(Q6Revenue { sum: 0, rows: 0 }));
    let c = plain(&ship, &zero_disc, &qty, &p_min);
    assert_eq!(check_against_oracle(&c), Ok(Q6Revenue { sum: 0, rows: 0 }));
    let disc6 = [6];
    let c = plain(&ship, &disc6, &qty, &p_min);
    let got = check_against_oracle(&c);
    assert!(matches!(got, Err(KernelError::MultiplyOverflow)));
    // Negative prices inside range are summed exactly.
    let ship3 = [8766; 3];
    let disc3 = [5, 6, 7];
    let qty3 = [1; 3];
    let price3 = [-100, -1, -7];
    let c = plain(&ship3, &disc3, &qty3, &price3);
    let got = check_against_oracle(&c).unwrap();
    assert_eq!(got.rows, 3);
    assert_eq!(got.sum, -100 * 5 - 6 - 7 * 7);
}

#[test]
fn decimal_and_date_boundaries() {
    let ships = [i32::MIN, Q6_SHIP_MIN - 1, Q6_SHIP_MIN, Q6_SHIP_MAX - 1, Q6_SHIP_MAX, i32::MAX];
    let discs = [i64::MIN, -1, Q6_DISCOUNT_MIN - 1, Q6_DISCOUNT_MIN, Q6_DISCOUNT_MAX, Q6_DISCOUNT_MAX + 1, i64::MAX];
    let qtys = [i64::MIN, -1, 0, Q6_QUANTITY_MAX - 1, Q6_QUANTITY_MAX, i64::MAX];
    let n = ships.len().max(discs.len()).max(qtys.len());
    let ship: Vec<i32> = (0..n).map(|i| ships[i % ships.len()]).collect();
    let disc: Vec<i64> = (0..n).map(|i| discs[i % discs.len()]).collect();
    let qty: Vec<i64> = (0..n).map(|i| qtys[i % qtys.len()]).collect();
    let price: Vec<i64> = (0..n).map(|i| (i as i64).pow(3)).collect();
    check_against_oracle(&plain(&ship, &disc, &qty, &price)).unwrap();
}

#[test]
fn random_differential_against_oracle() {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for round in 0..200 {
        let n = if round % 17 == 0 { 0 } else { (next() % 300) as usize };
        let mut ship = Vec::with_capacity(n);
        let mut disc = Vec::with_capacity(n);
        let mut qty = Vec::with_capacity(n);
        let mut price = Vec::with_capacity(n);
        for _ in 0..n {
            ship.push([8765, 8766, 9000, 9130, 9131][(next() % 5) as usize]);
            disc.push([-1, 0, 4, 5, 6, 7, 8, 100][(next() % 8) as usize]);
            qty.push([-1, 0, 2399, 2400, 3000][(next() % 5) as usize]);
            price.push(match next() % 8 {
                0 => i64::MIN,
                1 => i64::MAX,
                2 => (1 << 40) + 1,
                3 => -(1 << 40) - 1,
                _ => (next() % 2_000_000) as i64 - 1_000_000,
            });
        }
        let plain_cols = plain(&ship, &disc, &qty, &price);
        let _ = check_against_oracle(&plain_cols);
        // Same rows with random nulls and validity bytes one bit at a time.
        let mut b = Builder::default();
        for i in 0..n {
            let nulls = next() % 5;
            b.push(
                i,
                (nulls & 1 == 0).then_some(ship[i]),
                (nulls & 2 == 0).then_some(disc[i]),
                (nulls & 4 == 0).then_some(qty[i]),
                (nulls & 8 == 0).then_some(price[i]),
                next() % 4 != 0,
            );
        }
        let _ = check_against_oracle(&b.columns());
    }
}

#[test]
fn wrapper_validation_errors() {
    let c = Q6Columns {
        ship_dates: &[8766, 8766],
        ship_valid: None,
        discounts: &[6],
        discount_valid: None,
        quantities: &[1, 1],
        quantity_valid: None,
        prices: &[100, 100],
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
        ship_dates: &[8766; 17],
        ship_valid: Some(&[0xff; 2]),
        discounts: &[6; 17],
        discount_valid: None,
        quantities: &[1; 17],
        quantity_valid: None,
        prices: &[100; 17],
        price_valid: None,
    };
    assert!(matches!(
        q6_revenue(&c),
        Err(KernelError::ValidityTooShort {
            column: "ship_valid",
            rows: 17,
            need: 3,
            got: 2
        })
    ));
    // Extra validity bytes are fine.
    let c = Q6Columns {
        ship_dates: &[8766; 17],
        ship_valid: Some(&[0xff; 8]),
        discounts: &[6; 17],
        discount_valid: None,
        quantities: &[1; 17],
        quantity_valid: None,
        prices: &[100; 17],
        price_valid: None,
    };
    assert_eq!(
        q6_revenue(&c).unwrap(),
        Q6Revenue {
            sum: 100 * 6 * 17,
            rows: 17
        }
    );
}
