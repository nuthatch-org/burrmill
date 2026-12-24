# Spike: a columnar scan, filter and aggregate kernel in Blood

A standalone experiment, not part of burrmill. Nothing under `crates/` uses it, it is not a
workspace member, and Blood is pre-1.0 with no compatibility promise.

## Correctness first

**DuckDB differential: 627/627 passed; property/fuzz: 10000/10000 passed**
(damaged input: 1116/1116 refused cleanly; seeds 20261224 and 20261225; DuckDB v2.0.1).

| Category | Result |
|---|---|
| 0 TPC-H shaped and predicate boundaries | 51/51 |
| 1 NULLs | 36/36 |
| 2 Empty, single-row and batch boundaries | 99/99 |
| 3 High-cardinality and skewed keys | 18/18 |
| 4 Numeric boundaries, NaN, overflow (14 of them refused by both) | 389/389 |
| 5 String edge cases | 34/34 |
| 6 Damaged input (exit 2 with a message; no DuckDB oracle) | 1116/1116 |
| Property/fuzz, random inputs across the above | 10000/10000 |

## Speed, in one paragraph

On TPC-H SF10, one thread, warm, whole process: Q6 takes 1651 ms in Blood, 1628 ms in the Rust
twin, 1161 ms in DuckDB over Parquet and 2068 ms in burrmill. Q1 takes 2786 ms, 1798 ms,
2263 ms and 4171 ms. With 8 threads DuckDB and burrmill are several times faster than the
single-threaded kernels. Blood's kernel alone runs 11% (Q6) and 37% (Q1) slower than the same
algorithm in Rust. **The spike does not show Blood being faster than Rust, or this design
being faster than DuckDB end to end.** All numbers, including SF1, are in
[BENCHMARK.md](BENCHMARK.md).

## Found on the way

burrmill at `691f41b` differs from DuckDB on some of the same fixtures, one of them a wrong
answer: grouped `min`/`max` over a DOUBLE column holding NaN. See BENCHMARK.md.

## Layout

| Path | What |
|---|---|
| `blood/` | the kernel, `burrmill-blood q6\|q1 FILE`, `burrmill-blood agg FILE VALUE [KEY]` |
| `rust/` | `bkc-convert` (Parquet to BKC1) and `rust-kernel`, the Rust twin of Q6 and Q1 |
| `harness/` | differential, fuzz, damaged input, benchmark |
| `receipts/` | raw output of the recorded runs |
| `demo/` | the 25 second clip (`blood-kernel-demo.mp4`, `.gif`) and how it was made |

## BKC1, the file the kernels read

Little endian. `BKC1`, u32 column count, u64 row count, then per column: u8 type (1 i64,
2 date as i32 days, 3 f64, 4 string, 5 one byte), u8 has-validity, u8 decimal scale, u8 name
length, name, u64 payload length, u64 checksum, payload. A payload is the validity bytes (one
per row, only if nullable), then for strings `rows + 1` u64 offsets, then the values. The
checksum (word-wise FNV-1a) covers the payload, the column's header and the row count.
It detects accidents, not forgery.
