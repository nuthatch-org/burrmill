//! The twin of the Blood kernel for Q6 and Q1: same file, same layout, same algorithm,
//! overflow checks on. It separates what Blood costs or saves from what the redesign does.
//! usage: rust-kernel q6|q1 FILE.bkc [--timing]

use bkspike::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
// SAFETY: forwards every call to System unchanged and only counts.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        BYTES.fetch_add(l.size() as u64, Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}
#[global_allocator]
static A: Counting = Counting;

const MAX_PRODUCT: i64 = 999_999_999_999_999_999;

#[derive(Clone, Copy)]
struct Col<'a> {
    ty: u8,
    scale: u8,
    valid: Option<&'a [u8]>,
    data: &'a [u8],
}

impl Col<'_> {
    #[inline]
    fn ok(&self, i: usize) -> bool {
        self.valid.is_none_or(|v| v[i] != 0)
    }
    #[inline]
    fn i64(&self, i: usize) -> i64 {
        i64::from_le_bytes(self.data[i * 8..i * 8 + 8].try_into().unwrap())
    }
    #[inline]
    fn date(&self, i: usize) -> i32 {
        i32::from_le_bytes(self.data[i * 4..i * 4 + 4].try_into().unwrap())
    }
}

fn take<'a>(f: &mut &'a [u8], n: u64) -> Result<&'a [u8], String> {
    let n = usize::try_from(n).map_err(|_| "truncated file")?;
    let (a, b) = f.split_at_checked(n).ok_or("truncated file")?;
    *f = b;
    Ok(a)
}
fn u64le(f: &mut &[u8]) -> Result<u64, String> {
    Ok(u64::from_le_bytes(take(f, 8)?.try_into().unwrap()))
}

fn load<'a>(mut f: &'a [u8], want: &[(&str, u8)]) -> Result<(usize, Vec<Col<'a>>), String> {
    if take(&mut f, 4)? != MAGIC {
        return Err("bad magic".into());
    }
    let ncols = u32::from_le_bytes(take(&mut f, 4)?.try_into().unwrap());
    let rows = u64le(&mut f)?;
    let mut found: Vec<Option<Col>> = vec![None; want.len()];
    for _ in 0..ncols {
        let start = f;
        let h = take(&mut f, 4)?;
        let (ty, nulls, scale) = (h[0], h[1], h[2]);
        let name = take(&mut f, u64::from(h[3]))?;
        let head = &start[..4 + name.len()];
        let len = u64le(&mut f)?;
        let sum = u64le(&mut f)?;
        let payload = take(&mut f, len)?;
        if column_checksum(payload, head, rows) != sum {
            return Err("checksum mismatch".into());
        }
        let mut p = payload;
        let valid = if nulls != 0 {
            Some(take(&mut p, rows)?)
        } else {
            None
        };
        let width = match ty {
            I64 | F64 => 8,
            DATE => 4,
            CHAR1 => 1,
            _ => return Err("unsupported column type".into()),
        };
        if rows.checked_mul(width) != Some(p.len() as u64) {
            return Err("wrong column length".into());
        }
        if let Some(k) = want.iter().position(|w| w.0.as_bytes() == name) {
            if want[k].1 != ty {
                return Err(format!("column {} has the wrong type", want[k].0));
            }
            found[k] = Some(Col {
                ty,
                scale,
                valid,
                data: p,
            });
        }
    }
    if !f.is_empty() {
        return Err("trailing bytes".into());
    }
    let cols: Option<Vec<Col>> = found.into_iter().collect();
    let cols = cols.ok_or("missing column")?;
    if cols.iter().any(|c| c.ty == I64 && c.scale != 2) {
        return Err("decimal scale must be 2".into());
    }
    Ok((rows as usize, cols))
}

fn mul(a: i64, b: i64) -> Result<i64, String> {
    a.checked_mul(b)
        .filter(|p| (-MAX_PRODUCT..=MAX_PRODUCT).contains(p))
        .ok_or_else(|| "overflow in DECIMAL(18) multiplication".to_string())
}

#[allow(clippy::manual_range_contains)] // written as the Blood kernel writes it
fn q6(n: usize, c: &[Col]) -> Result<String, String> {
    let [ship, disc, qty, price] = [c[0], c[1], c[2], c[3]];
    let (mut sum, mut any) = (0i128, false);
    for i in 0..n {
        if !ship.ok(i) || !disc.ok(i) || !qty.ok(i) {
            continue;
        }
        let s = ship.date(i);
        let d = disc.i64(i);
        if s >= 8766 && s < 9131 && d >= 5 && d <= 7 && qty.i64(i) < 2400 && price.ok(i) {
            sum += i128::from(mul(price.i64(i), d)?);
            any = true;
        }
    }
    Ok(if any {
        format!("revenue\n{sum}\n")
    } else {
        "revenue\n\\N\n".into()
    })
}

/// count, then per sum: (value, non-null count). qty, price, disc_price, charge, discount.
#[derive(Clone, Copy, Default)]
struct Group {
    rows: u64,
    sum: [i128; 5],
    n: [u64; 5],
}

fn q1(n: usize, c: &[Col]) -> Result<String, String> {
    let [ship, flag, status, qty, price, disc, tax] = [c[0], c[1], c[2], c[3], c[4], c[5], c[6]];
    // Slot per (flag, status); 256 stands for NULL.
    let mut slot = vec![0u32; 257 * 257];
    let mut groups: Vec<(usize, Group)> = Vec::with_capacity(8);
    for i in 0..n {
        if !ship.ok(i) || ship.date(i) > 10471 {
            continue;
        }
        let f = if flag.ok(i) {
            usize::from(flag.data[i])
        } else {
            256
        };
        let s = if status.ok(i) {
            usize::from(status.data[i])
        } else {
            256
        };
        let key = f * 257 + s;
        if slot[key] == 0 {
            groups.push((key, Group::default()));
            slot[key] = groups.len() as u32;
        }
        let g = &mut groups[slot[key] as usize - 1].1;
        g.rows += 1;
        macro_rules! add {
            ($k:expr, $v:expr) => {{
                g.sum[$k] += i128::from($v);
                g.n[$k] += 1;
            }};
        }
        let (q, p, d, t) = (qty.ok(i), price.ok(i), disc.ok(i), tax.ok(i));
        if q {
            add!(0, qty.i64(i));
        }
        if p {
            add!(1, price.i64(i));
        }
        if d {
            add!(4, disc.i64(i));
        }
        if p && d {
            let dp = mul(
                price.i64(i),
                100i64.checked_sub(disc.i64(i)).ok_or("overflow")?,
            )?;
            add!(2, dp);
            if t {
                add!(
                    3,
                    mul(dp, 100i64.checked_add(tax.i64(i)).ok_or("overflow")?)?
                );
            }
        }
    }
    let hex = |k: usize| {
        if k == 256 {
            "\\N".to_string()
        } else {
            format!("{k:02X}")
        }
    };
    let sum = |g: &Group, k: usize| {
        if g.n[k] == 0 {
            "\\N".to_string()
        } else {
            g.sum[k].to_string()
        }
    };
    // As DuckDB 2.0.1: avg(x) beside sum(x) is the sum as a double over the count; avg(discount),
    // with no sum beside it, is the sum over count times scale.
    let avg = |g: &Group, k: usize| {
        if g.n[k] == 0 {
            "\\N".to_string()
        } else {
            let (x, n) = (g.sum[k] as f64, g.n[k] as f64);
            let v = if k == 4 {
                x / (n * 100.0)
            } else {
                x / 100.0 / n
            };
            format!("f{}", v.to_bits())
        }
    };
    groups.sort_by_key(|g| g.0);
    let mut out = String::from(
        "returnflag,linestatus,sum_qty,sum_base_price,sum_disc_price,sum_charge,avg_qty,avg_price,avg_disc,count_order\n",
    );
    for (key, g) in &groups {
        out += &[
            hex(key / 257),
            hex(key % 257),
            sum(g, 0),
            sum(g, 1),
            sum(g, 2),
            sum(g, 3),
            avg(g, 0),
            avg(g, 1),
            avg(g, 4),
            g.rows.to_string(),
        ]
        .join(",");
        out.push('\n');
    }
    Ok(out)
}

fn run(query: &str, path: &str, timing: bool) -> Result<(), String> {
    let start = Instant::now();
    let file = std::fs::read(path).map_err(|e| format!("cannot read {path}: {e}"))?;
    let want: &[(&str, u8)] = match query {
        "q6" => &[
            ("l_shipdate", DATE),
            ("l_discount", I64),
            ("l_quantity", I64),
            ("l_extendedprice", I64),
        ],
        "q1" => &[
            ("l_shipdate", DATE),
            ("l_returnflag", CHAR1),
            ("l_linestatus", CHAR1),
            ("l_quantity", I64),
            ("l_extendedprice", I64),
            ("l_discount", I64),
            ("l_tax", I64),
        ],
        _ => return Err("query must be q6 or q1".into()),
    };
    let (n, cols) = load(&file, want)?;
    let loaded = start.elapsed();
    let (a0, b0) = (ALLOCS.load(Relaxed), BYTES.load(Relaxed));
    let k = Instant::now();
    let out = if query == "q6" {
        q6(n, &cols)?
    } else {
        q1(n, &cols)?
    };
    let kernel = k.elapsed();
    let (a1, b1) = (ALLOCS.load(Relaxed), BYTES.load(Relaxed));
    print!("{out}");
    if timing {
        eprintln!(
            "load_ns={} kernel_ns={} kernel_allocs={} kernel_alloc_bytes={} total_allocs={a1}",
            loaded.as_nanos(),
            kernel.as_nanos(),
            a1 - a0,
            b1 - b0
        );
    }
    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let timing = args.iter().any(|a| a == "--timing");
    let result = match args.as_slice() {
        [q, p, ..] => run(q, p, timing),
        _ => Err("usage: rust-kernel q6|q1 FILE [--timing]".into()),
    };
    if let Err(e) = result {
        eprintln!("error: {e}");
        std::process::exit(2);
    }
}
