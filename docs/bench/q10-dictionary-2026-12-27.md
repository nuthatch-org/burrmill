# Q10 dictionary lookups at SF10, 27 December 2026

**Inferred.** Keep the current decoder. Across ten interleaved pairs the
median saving was 38 ms, smaller than the 123 ms median absolute deviation
of the paired savings. The apparent improvement in one decode profile
did not translate into a reliable end-to-end gain.

## Where Q10 spent time

**Measured.** At eight threads and 2 GiB, the lineitem scan decoded 59.99 M
rows before the return-flag filter kept 14.81 M. Its decode time was about
three times the compute time of the largest join. These EXPLAIN ANALYZE
counters sum time across workers and can exceed query wall time.
The profiles ran separately from the pairs. This follows up on
[#433](https://github.com/nuthatch-org/burrmill/issues/433) and the
[SF10 baseline](tpch-sf10-baseline-2026-12-14.md).

| Operator and counter | Base ms | Trial ms |
| --- | ---: | ---: |
| lineitem decode | 2900 | 2560 |
| orders to lineitem hash join compute | 953 | 919 |
| return-flag filter compute | 784 | 775 |
| orders decode | 695 | 634 |
| customer decode | 583 | 559 |
| partial aggregate compute | 533 | 522 |

**Measured.** The lineitem scan read 415.3 MB of compressed extended price,
160.3 MB of order key, 30.24 MB of discount and 14.74 MB of return flag.
A footer sample from `lineitem.14.parquet` listed RLE_DICTIONARY for all four.
The trial checked each dictionary index during lookup.

## Interleaved measurements

**Measured.** Both builds matched bundled DuckDB 1.5.4 on Q10 at SF1 and
SF10 using the bench's ordered answer comparison. All timed runs reported
0 MiB spilled. Load is the one-minute host average immediately before launch.
Pool peaks are Burrmill's counters in MiB. Positive savings favor the trial.

| Pair | First | Base load | Trial load | Base ms | Trial ms | Saved ms | Base pool | Trial pool |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Base | 30.86 | 32.48 | 1415 | 1229 | 186 | 323 | 321 |
| 2 | Trial | 32.48 | 32.48 | 1226 | 1230 | -4 | 314 | 323 |
| 3 | Base | 32.48 | 34.04 | 1723 | 1578 | 145 | 318 | 322 |
| 4 | Trial | 36.12 | 34.04 | 2053 | 1768 | 285 | 322 | 320 |
| 5 | Base | 36.12 | 36.12 | 2022 | 2288 | -266 | 322 | 324 |
| 6 | Trial | 41.10 | 39.89 | 1783 | 1759 | 24 | 320 | 323 |
| 7 | Base | 41.10 | 41.10 | 1762 | 1863 | -101 | 326 | 320 |
| 8 | Trial | 42.22 | 42.22 | 2014 | 2019 | -5 | 323 | 323 |
| 9 | Base | 43.40 | 43.40 | 1867 | 1815 | 52 | 321 | 321 |
| 10 | Trial | 43.93 | 43.40 | 2107 | 1817 | 290 | 326 | 321 |

**Measured.** The first five pairs had a median saving of 145 ms.
With rising load I repeated the five pairs starting with the trial.
The median saving fell to 24 ms. The trial won three pairs in each set.

## Reproduction

**Measured.** Both binaries came from `d236e5431382cf80c3218fcacd60ecbe7ae51b33`.
I used a temporary yatr task running `cargo build --locked --release -p burrmill-bench`
with `CARGO_BUILD_JOBS=6` and saved each executable separately. For the trial
I replaced the block from `const CHUNK` through the remainder loop in
`RleDecoder::get_batch_with_dict` in `vendor/parquet/src/encodings/rle.rs` with

```rust
let out = &mut buffer[values_read..values_read + num_values];
for (b, &i) in out.iter_mut().zip(&index_buf[..num_values]) {
    let value = dict.get(i as usize).ok_or_else(|| oob(i as u32, dict.len()))?;
    b.clone_from(value);
}
```

**Inferred.** Checking each index at lookup could avoid the maximum reduction
over each group of 16 indices. It also introduces a bounds check per lookup.
The trial changes only the bit-packed part of dictionary expansion.

**Measured.** I used the retained tpchgen Parquet directories and the bench's
default temporary spill directory. Each invocation started a fresh process.
The answer checks and profiles warmed the file cache before the five pairs.
For each binary I ran the equivalent of

```sh
export THREADS=8 BUDGET=2147483648 QUERIES=10 RUNS=1
export DIR="$HOME/burrmill-orchestra/data/tpch/sf10"
DIR="${DIR%10}1" "$bin" tpch
"$bin" tpch
ENGINE=burrmill ANALYZE=1 "$bin" tpch
# Once per pair, in the order above
cut -d' ' -f1 /proc/loadavg
ENGINE=burrmill "$bin" tpch
```
