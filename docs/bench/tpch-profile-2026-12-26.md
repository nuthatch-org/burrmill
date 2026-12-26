# TPC-H shipping profile, 2026-12-26

## What changed

`docs/bench/` TPC-H instructions and shared scripts now build and run `burrmill-bench` with the
shipping CLI profile (`cargo build --locked --profile cli -p burrmill-bench`,
`target/cli/burrmill-bench`). Historical receipts under `docs/bench/` are left as history. The
December 14 commands record a plain **release** build (`cargo build --locked --release`) and a
temporary timing driver; the dated notes that record a build (`tpch-tax.md`,
`q21-spill-2026-12-10.md`, `reprofile-sf10-2026-12-11.md`, `scan-profile-decode-2026-12-11.md`,
`reader-sample-q7-q19-2026-12-12.md`, `late-materialisation-2026-12-10.md`, `csv-ingest.md`,
`json-ingest.md`) also used plain `--release`. Receipts without a recorded build have an unknown
profile. The two `[profile]` sections were not changed.

## Measured setup

Base and benchmark source: `d725a7a03c41fe4316957140ad29eab55c42427f`. This change touches only
`docs/bench/`, so the unmodified `main` base and this branch have the same Rust source and Cargo
profiles (`git diff origin/main..HEAD -- crates Cargo.toml Cargo.lock` is empty). Host
`pepe-thinkpad`, Intel Core i9-13980HX (32 logical CPUs), 62 GiB, Linux
6.12.94+deb13-amd64, rustc 1.95.0 (59807616e), cargo 1.95.0, tpchgen-cli 4.0.0, mold linker.
DuckDB CLI `v2.0.1 (Cyanoptera) 8d78114e90`, archive SHA-256
`b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca` (matches the pinned digest).

Binaries and commands (run from the repository root):

- `cli`: `cargo build --locked --profile cli -p burrmill-bench`
  (profile `cli` inherits release, `lto = true`, `codegen-units = 1`, `strip = true`), sha256
  prefix `4b6565a2ab3637d4`, 147,746,304 bytes, saved as `.tpch-session/burrmill-bench-cli`.
- `release` control: `cargo build --locked --release -p burrmill-bench` (no LTO, 16 codegen
  units), sha256 prefix `dfafdcf22f238894`, 261,441,176 bytes, saved as
  `.tpch-session/burrmill-bench-release`.
- `release+alloc-stats`: same release command plus `--features alloc-stats` (global allocator
  switched to the counting `System` wrapper; used only for allocation counts), sha256 prefix
  `ff8718b5ba42c15d`, saved as `.tpch-session/burrmill-bench-release-alloc`.

The measurement builds include a temporary driver patch (`tpch-profile-2026-12-26-driver.patch`,
not committed to `crates/`): `STRICT=1` compares encoded rows bit-for-bit (exact strings, ordered
for `ORDER BY` queries and as a sorted multiset otherwise) instead of the stock float tolerance,
and with `--features alloc-stats` it prints per-query `GlobalAlloc` allocation counts. No engine or
query code changed.

Datasets, generated with the same commands as the December 14 receipt:

```sh
for sf in 1 10; do
  tpchgen-cli parquet -s "$sf" --parts=16 --output-dir=".tpch-session/sf$sf"
done
```

`sf1` is 349 MiB and `sf10` is 3.7 GiB on disk.

## Method and limits

- **Parity.** `ENGINE=both RUNS=1 STRICT=1 THREADS=8` over all 22 queries against the DuckDB
  2.0.1 CLI, which returns its answers through a Parquet file encoded by the same Arrow row
  encoder as Burrmill's. Both binaries passed 22/22 at SF1 and 22/22 at SF10, 0 refused, 0
  different. This includes the decimal `avg` in Q1 and Q17. Raw output:
  `.tpch-session/cli-sf{1,10}-parity.txt`, `.tpch-session/release-sf{1,10}-parity.txt`.
- **Cold and warm medians.** 10 samples per query, 8 threads, 2 GiB budget, spilling to a
  temporary directory. Each sample is a fresh process with `ENGINE=burrmill RUNS=1 QUERIES=q`,
  so the bench's own query timer is read for that one query. Warm samples follow one unmeasured
  warm-up pass over all 22 queries. Cold samples evict every Parquet file under the dataset
  directory with `posix_fadvise(POSIX_FADV_DONTNEED)` in the orchestrator before each process is
  spawned (the same eviction call `nuthatch` uses; root is not available to drop page caches).
  Engine open and Parquet metadata reading happen before the timer and are not in these numbers.
  The median is the mean of the 5th and 6th of 10 sorted samples. DuckDB rows use the same
  fresh-process loop with `ENGINE=duckdb`; its time is the CLI's `.timer` statement time, view
  setup is outside the timer, and eviction is before the spawn.
- **Peak RSS.** `VmHWM` after `/proc/self/clear_refs` is reset immediately before the query (the
  bench's existing per-query metric). It counts the calling process after the reset, not engine
  open memory; each sample is a fresh process.
- **Allocations.** From the `release+alloc-stats` binary, one warm run per query at 8 threads,
  counting Rust `GlobalAlloc::alloc` calls (not `realloc`, not C/C++ allocations).
- **Host load was not controlled.** The host is shared and other services kept a one-minute load
  average between about 2.5 and 17 during these runs; the per-query ranges in the raw sample
  logs show the noise. Timing tables are medians of measured samples, not a controlled A/B. The
  cold runs were also affected by the shared page cache and disk.

## Answers and parity

Both `cli` and `release` binaries were compared with DuckDB 2.0.1 `STRICT=1` at SF1 and SF10,
8 threads:

| Binary | SF1 | SF10 |
|---|---|---|
| `cli` | 22 same, 0 refused, 0 different | 22 same, 0 refused, 0 different |
| `release` | 22 same, 0 refused, 0 different | 22 same, 0 refused, 0 different |

## Results, 8 threads, n=10 medians

### cli SF1 8 threads

| Q | warm median ms | cold median ms | peak RSS MiB | allocations |
|---|---:|---:|---:|---:|
| Q1 | 76.0 | 119.0 | 231 | 213954 |
| Q2 | 39.0 | 63.0 | 222 | 395062 |
| Q3 | 73.0 | 160.0 | 309 | 321344 |
| Q4 | 46.5 | 101.0 | 218 | 165666 |
| Q5 | 80.0 | 162.5 | 285 | 340721 |
| Q6 | 41.0 | 90.0 | 227 | 206673 |
| Q7 | 82.5 | 267.5 | 261 | 416222 |
| Q8 | 83.0 | 261.0 | 298 | 425748 |
| Q9 | 113.0 | 201.5 | 452 | 394593 |
| Q10 | 89.0 | 157.0 | 374 | 358824 |
| Q11 | 24.0 | 45.0 | 228 | 120548 |
| Q12 | 48.0 | 107.0 | 229 | 320297 |
| Q13 | 60.0 | 91.0 | 333 | 126866 |
| Q14 | 66.5 | 124.0 | 289 | 183852 |
| Q15 | 51.0 | 104.5 | 285 | 152892 |
| Q16 | 51.5 | 60.5 | 241 | 354814 |
| Q17 | 86.0 | 166.0 | 233 | 319282 |
| Q18 | 81.0 | 167.5 | 252 | 213835 |
| Q19 | 62.5 | 194.5 | 261 | 503342 |
| Q20 | 53.5 | 143.5 | 238 | 353570 |
| Q21 | 147.0 | 213.0 | 939 | 355454 |
| Q22 | 33.5 | 52.0 | 215 | 731110 |
| total | 1487.5 | 3051.0 | max 939 | |

### release SF1 8 threads

| Q | warm median ms | cold median ms | peak RSS MiB | allocations |
|---|---:|---:|---:|---:|
| Q1 | 124.0 | 154.0 | 144 | 213954 |
| Q2 | 37.5 | 59.0 | 137 | 395062 |
| Q3 | 99.0 | 164.0 | 186 | 321344 |
| Q4 | 43.5 | 100.0 | 132 | 165666 |
| Q5 | 65.5 | 151.5 | 169 | 340721 |
| Q6 | 38.0 | 87.5 | 150 | 206673 |
| Q7 | 80.0 | 202.0 | 185 | 416222 |
| Q8 | 85.0 | 199.0 | 188 | 425748 |
| Q9 | 131.5 | 209.5 | 342 | 394593 |
| Q10 | 89.0 | 156.0 | 253 | 358824 |
| Q11 | 26.5 | 40.5 | 157 | 120548 |
| Q12 | 46.5 | 107.5 | 146 | 320297 |
| Q13 | 55.5 | 88.5 | 215 | 126866 |
| Q14 | 53.0 | 128.0 | 177 | 183852 |
| Q15 | 47.0 | 105.0 | 168 | 152892 |
| Q16 | 46.0 | 90.5 | 161 | 354814 |
| Q17 | 95.5 | 167.0 | 154 | 319282 |
| Q18 | 81.5 | 168.5 | 173 | 213835 |
| Q19 | 71.0 | 190.5 | 180 | 503342 |
| Q20 | 55.5 | 133.0 | 149 | 353570 |
| Q21 | 179.0 | 243.0 | 775 | 355454 |
| Q22 | 30.5 | 51.0 | 135 | 731110 |
| total | 1580.5 | 2995.5 | max 775 | |

### duckdb SF1 8 threads

| Q | warm median ms | cold median ms | peak RSS MiB | allocations |
|---|---:|---:|---:|---:|
| Q1 | 71.0 | 69.0 | 311 | - |
| Q2 | 52.0 | 52.5 | 353 | - |
| Q3 | 63.5 | 59.5 | 337 | - |
| Q4 | 46.5 | 44.0 | 272 | - |
| Q5 | 67.0 | 67.0 | 335 | - |
| Q6 | 39.0 | 40.0 | 242 | - |
| Q7 | 83.0 | 91.5 | 330 | - |
| Q8 | 111.5 | 85.0 | 418 | - |
| Q9 | 148.0 | 140.5 | 489 | - |
| Q10 | 64.5 | 60.0 | 259 | - |
| Q11 | 52.5 | 56.5 | 198 | - |
| Q12 | 37.5 | 49.5 | 259 | - |
| Q13 | 92.0 | 94.0 | 385 | - |
| Q14 | 59.5 | 58.5 | 337 | - |
| Q15 | 70.5 | 66.0 | 285 | - |
| Q16 | 48.5 | 46.5 | 258 | - |
| Q17 | 58.5 | 66.0 | 308 | - |
| Q18 | 83.5 | 83.0 | 309 | - |
| Q19 | 48.0 | 43.0 | 231 | - |
| Q20 | 76.5 | 78.0 | 217 | - |
| Q21 | 149.0 | 136.5 | 405 | - |
| Q22 | 42.0 | 34.0 | 236 | - |
| total | 1564.0 | 1520.5 | max 489 | |

### cli SF10 8 threads

| Q | warm median ms | cold median ms | peak RSS MiB | allocations |
|---|---:|---:|---:|---:|
| Q1 | 678.0 | 782.5 | 282 | 1436968 |
| Q2 | 124.0 | 317.0 | 245 | 763291 |
| Q3 | 530.5 | 1242.0 | 420 | 1649075 |
| Q4 | 222.5 | 797.0 | 296 | 889377 |
| Q5 | 560.0 | 1378.5 | 357 | 1153406 |
| Q6 | 274.5 | 682.5 | 286 | 1454307 |
| Q7 | 655.0 | 2166.0 | 363 | 1748320 |
| Q8 | 616.5 | 1778.5 | 414 | 1471592 |
| Q9 | 1104.5 | 1912.5 | 1897 | 1706084 |
| Q10 | 675.5 | 1305.0 | 825 | 1698988 |
| Q11 | 82.0 | 246.0 | 273 | 234670 |
| Q12 | 297.0 | 1065.0 | 265 | 2111797 |
| Q13 | 519.5 | 740.0 | 510 | 762073 |
| Q14 | 316.0 | 988.5 | 443 | 900548 |
| Q15 | 333.5 | 881.0 | 397 | 757594 |
| Q16 | 129.5 | 226.0 | 528 | 633283 |
| Q17 | 522.0 | 1399.5 | 259 | 1450928 |
| Q18 | 590.0 | 1552.5 | 392 | 991668 |
| Q19 | 432.0 | 2274.5 | 291 | 2502036 |
| Q20 | 394.5 | 1312.0 | 317 | 1307980 |
| Q21 | 1068.5 | 2140.0 | 1338 | 4842794 |
| Q22 | 154.0 | 227.5 | 262 | 6415139 |
| total | 10279.5 | 25414.0 | max 1897 | |

### release SF10 8 threads

| Q | warm median ms | cold median ms | peak RSS MiB | allocations |
|---|---:|---:|---:|---:|
| Q1 | 804.0 | 726.5 | 300 | 1436968 |
| Q2 | 146.5 | 266.0 | 257 | 763291 |
| Q3 | 584.5 | 1007.5 | 431 | 1649075 |
| Q4 | 299.5 | 631.0 | 317 | 889377 |
| Q5 | 633.5 | 1058.0 | 363 | 1153406 |
| Q6 | 315.5 | 531.0 | 299 | 1454307 |
| Q7 | 727.5 | 1843.0 | 373 | 1748320 |
| Q8 | 764.0 | 1440.0 | 417 | 1471592 |
| Q9 | 1652.0 | 1556.0 | 1894 | 1706084 |
| Q10 | 775.0 | 1198.0 | 830 | 1698988 |
| Q11 | 94.5 | 254.0 | 299 | 234670 |
| Q12 | 311.0 | 934.5 | 283 | 2111797 |
| Q13 | 637.0 | 600.5 | 514 | 762073 |
| Q14 | 402.0 | 844.5 | 431 | 900548 |
| Q15 | 357.5 | 698.0 | 406 | 757594 |
| Q16 | 148.0 | 229.5 | 557 | 633283 |
| Q17 | 529.0 | 1323.0 | 281 | 1450928 |
| Q18 | 651.5 | 1233.5 | 409 | 991668 |
| Q19 | 566.0 | 1792.5 | 310 | 2502036 |
| Q20 | 461.0 | 944.0 | 330 | 1307980 |
| Q21 | 1380.5 | 1795.5 | 1348 | 4842794 |
| Q22 | 190.0 | 241.5 | 275 | 6415139 |
| total | 12430.0 | 21148.0 | max 1894 | |

### duckdb SF10 8 threads

| Q | warm median ms | cold median ms | peak RSS MiB | allocations |
|---|---:|---:|---:|---:|
| Q1 | 572.5 | - | 793 | - |
| Q2 | 197.5 | - | 436 | - |
| Q3 | 404.0 | - | 541 | - |
| Q4 | 193.0 | - | 382 | - |
| Q5 | 471.5 | - | 567 | - |
| Q6 | 207.0 | - | 354 | - |
| Q7 | 500.5 | - | 688 | - |
| Q8 | 637.0 | - | 823 | - |
| Q9 | 1096.0 | - | 1287 | - |
| Q10 | 517.0 | - | 966 | - |
| Q11 | 115.5 | - | 396 | - |
| Q12 | 255.5 | - | 373 | - |
| Q13 | 752.0 | - | 1240 | - |
| Q14 | 362.5 | - | 623 | - |
| Q15 | 310.5 | - | 618 | - |
| Q16 | 144.5 | - | 591 | - |
| Q17 | 490.0 | - | 473 | - |
| Q18 | 648.0 | - | 1200 | - |
| Q19 | 427.0 | - | 481 | - |
| Q20 | 394.5 | - | 592 | - |
| Q21 | 1052.0 | - | 2399 | - |
| Q22 | 120.0 | - | 389 | - |
| total | 9868.0 | - | max 2399 | |

## Profile gap (cli against plain release)

At SF10, 8 threads, warm: summed medians are **10279.5 ms** with `--profile cli` and
**12430.0 ms** with plain `--release`, a 17.3% lower sum with the shipping profile, and `cli` is
faster on all 22 queries in this window. At SF1, 8 threads, warm: 1487.5 ms against 1580.5 ms
(5.9% lower), with per-query noise from the shared host.

Cold does not show the same ordering in these two windows: summed medians are 25414.0 ms (`cli`)
and 21148.0 ms (`release`). The cold runs were separate windows on a shared host and disk, and
their per-query ranges are wider; this receipt does not claim a cold profile gap. The release
binary is kept only as the labelled diagnostic control requested in the brief; the benchmark
binary for every table and parity check is the `cli` profile.

## Other engines

- **DuckDB 2.0.1 CLI**, 8 threads, SF10: warm summed medians 9868.0 ms, so `cli` is 4.2% slower on
  the summed medians (per-query results are mixed). SF1: DuckDB 1564.0 ms against `cli` 1487.5 ms.
  DuckDB SF1 cold summed medians (1520.5 ms) are below its warm value in this window; that is
  host-load noise and shows why the cold numbers are not a clean A/B.
- **burrmill-blood**: not measured. It is a separate Blood-language rewrite in its own repository
  with only Q1/Q6 kernels in its harness, no `blood` toolchain is installed on this host, and its
  recorded receipts are from an Apple M5 Pro. No same-host 22-query comparison exists here.
- **1 thread at SF10 and SF1**: not measured in this session. All tables above are 8 threads.
- **DuckDB SF10 cold**: not measured. The fresh-CLI loop was stopped at Q7 because process spawn
  wall time grew to several seconds under the shared host load; DuckDB SF1 cold is reported.

## What isn't proven yet

- 1-thread cold and warm medians, and any SF10 1-thread run.
- A controlled-load A/B: the host is shared and load1 moved between about 2.5 and 17 during these
  windows; the medians are measured samples, not a quiet-host comparison. Cold is especially
  affected.
- `burrmill-blood`, as above.
- Before/after on separate binaries: the base and branch have identical Rust source (this change
  is docs only), so one binary per profile covers both; there is no engine-code delta to show.
- Adversarial cases, Miri, sanitizers and fuzzing: no engine, query, parser or `unsafe` code was
  changed. The temporary driver patch adds no `unsafe`; it is not committed. Existing unit tests
  and sqllogictest are unaffected by the docs change; see the PR's CI status.
- Allocation counts cover Rust `GlobalAlloc::alloc` calls in the `release+alloc-stats` build
  only, not C++ allocations or `realloc`.
- The old December 14 baseline used a different driver (paired runs, five samples, unverified
  answers) and plain release, so its numbers are not directly comparable with these.

## Reproduction

```sh
# in the worktree with the temporary driver patch applied:
#   git apply docs/bench/tpch-profile-2026-12-26-driver.patch
cargo build --locked --profile cli -p burrmill-bench
cargo build --locked --release -p burrmill-bench
cargo build --locked --release -p burrmill-bench --features alloc-stats
for sf in 1 10; do
  tpchgen-cli parquet -s "$sf" --parts=16 --output-dir=".tpch-session/sf$sf"
done
# parity: STRICT answer comparison against DuckDB 2.0.1
DIR=.tpch-session/sf10 THREADS=8 RUNS=1 STRICT=1 DUCKDB=.tpch-session/duckdb \
  TMPDIR=.tpch-session/tmp target/cli/burrmill-bench tpch
# timing: one fresh process per query, RUNS=1, n=10 warm and cold samples per query
```

Raw per-sample values are in `tpch-profile-2026-12-26-samples.txt`: one line per engine, SF,
phase and query, ten sorted millisecond samples. Driver patch:
`tpch-profile-2026-12-26-driver.patch`.
