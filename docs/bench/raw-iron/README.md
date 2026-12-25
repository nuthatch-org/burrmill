# TPC-H SF10 Q6 and Q1 over Parquet, pass 1 (2026-12-25)

The target was to beat both DuckDB 2.0.1 and `burrmill-blood` `4d7e335` on both queries. **It was
not reached.** At 8 threads warm, Q6 is level with DuckDB and 22% behind Blood; Q1 is 8% behind
DuckDB and 2.2 times Blood.

## What changed

The `burrmill` CLI uses mimalloc on `aarch64-apple-darwin`. A `tpch` build profile (fat LTO, one
codegen unit, line tables, not stripped) was added for measuring; `release` and `cli` are unchanged.

## Results

Whole fresh process per run, decode included, n=10, median (min-max) ms. Engines interleaved.
`base` is `d725a7a` built with `--profile cli`. `new` is the `tpch` profile with
`RUSTFLAGS="-C target-cpu=native"`, then `strip`.

| Query | Threads | Cache | base | new | DuckDB | Blood |
|---|---:|---|---:|---:|---:|---:|
| Q6 | 1 | cold | 973.5 (950.2-985.6) | 958.6 (949.0-967.3) | 550.2 (530.3-558.7) | 928.9 (916.3-945.8) |
| Q6 | 1 | warm | 653.5 (644.1-664.0) | 634.3 (618.2-649.9) | 542.0 (531.2-550.7) | 555.5 (545.7-567.7) |
| Q6 | 8 | cold | 194.0 (186.9-198.0) | 173.7 (167.9-175.9) | 125.3 (123.8-126.9) | 170.4 (165.7-175.8) |
| Q6 | 8 | warm | 140.8 (138.9-143.5) | 113.0 (111.6-114.9) | 114.5 (112.8-117.6) | 92.5 (90.0-95.9) |
| Q1 | 1 | cold | 2203.9 (2142.1-2318.4) | 2186.3 (2152.4-2276.0) | 1465.6 (1452.9-1568.3) | 1239.4 (1217.2-1319.6) |
| Q1 | 1 | warm | 1959.1 (1879.4-1973.6) | 1941.0 (1836.1-1965.7) | 1560.0 (1499.9-1625.8) | 872.5 (848.2-886.5) |
| Q1 | 8 | cold | 381.0 (374.8-388.3) | 348.4 (343.0-355.1) | 281.8 (277.2-288.2) | 226.0 (222.1-230.2) |
| Q1 | 8 | warm | 326.5 (322.9-330.3) | 294.2 (290.0-299.7) | 273.2 (270.9-282.7) | 135.5 (132.4-137.6) |

| Peak RSS MiB (highest over cold and warm) | base | new | DuckDB | Blood |
|---|---:|---:|---:|---:|
| Q6, 1 thread / 8 threads | 46 / 86 | 58 / 176 | 63 / 178 | 12 / 90 |
| Q1, 1 thread / 8 threads | 48 / 108 | 68 / 185 | 516 / 662 | 13 / 106 |

Binary bytes: base 74,319,328; new 72,316,640 (a different profile and strip step, so not a size
comparison); DuckDB 66,039,328; Blood 699,643.

Separating the two changes (`ablation-sf10-m5pro.json`, n=7, warm, 8 threads): Q6 base 145.9,
native 144.3, native with mimalloc 117.0; Q1 332.8, 333.4, 301.1. `target-cpu=native` did nothing
measurable. All of the gain is the allocator.

## The build that ships

`--profile cli`, no `target-cpu`, before and after mimalloc (`shipped-sf10-m5pro.json`, n=10,
8 threads, load 2.7 to 5.0, a quieter window than the table above):

| Query | Cache | cli without mimalloc | cli with mimalloc | DuckDB |
|---|---|---:|---:|---:|
| Q6 | cold | 171.1 (166.8-175.1) | 155.4 (153.4-157.6) | 116.1 (114.9-117.8) |
| Q6 | warm | 131.0 (128.5-134.3) | 103.9 (102.8-105.3) | 107.2 (105.7-108.4) |
| Q1 | cold | 339.2 (334.7-357.3) | 313.3 (311.1-1076.7) | 259.7 (257.8-267.0) |
| Q1 | warm | 304.3 (302.0-315.0) | 273.9 (269.3-282.2) | 249.7 (247.2-257.2) |

Binary bytes: 74,319,328 before, 74,735,552 after. Blood was not rerun in this window, so these
rows are not compared with it.

## CI on this host

`yatr run ci` does not pass on macOS 26 arm64, for reasons outside this change. Passing:
`agents-check`, `attribution`, `fmt-check`, `fuzz-lock`, `dist-test`, `lint`, `test`, `cli`,
`ingest`, `ingest-size`, `tab`. Not passing or not run:

- `deny`: new advisories RUSTSEC-2026-0555 (`chrono-tz`) and RUSTSEC-2026-0542 (`humantime`),
  unmaintained crates already in the graph.
- `claims-check`, `changelog-check`: their self-tests use GNU `sed -i`. The checks themselves
  (`scripts/claims-check.sh`, `scripts/changelog-check.sh`) pass.
- `bench-lint`: `posix_fadvise` is Linux only.
- `tab-build`, `engine-size`: no C compiler for `wasm32-unknown-unknown` (`zstd-sys`).
- `sqllogictest`: `ulimit -v` is refused on macOS. It did not run; no engine code changed.

## Host and inputs

Apple M5 Pro, arm64, 18 CPUs (6 + 12), 48 GiB, macOS 26.5.1. rustc 1.95.0. DuckDB v2.0.1
`8d78114e90` (official `osx-arm64` CLI). Blood 0.0.22 `#609f4152`, built with
`SKIP_BURRMILL=1 scripts/build.sh`. Load average 6.5 before and 6.9 after: **another job shared the
host**, so small differences are not to be trusted.

`tpchgen-cli` 4.0.0, `-s 10 --tables=lineitem --parts=16` (and `-s 1` for parity), Snappy, 16 files,
528 row groups. File hashes are in `sf10-m5pro.json`. Cold is `msync(MS_INVALIDATE)` on the inputs
before every run, 0% resident by `mincore`; binaries stay cached.

```
RUSTFLAGS="-C target-cpu=native" cargo build --profile tpch -p burrmill-cli
python3 docs/bench/raw-iron/bench.py --data <sf10> --duckdb <duckdb> --burrmill base=<bin> \
  --burrmill new=<bin> --blood <burrmill-blood> --runs 10 --out sf10-m5pro.json
python3 docs/bench/raw-iron/parity.py --duckdb <duckdb> --burrmill <bin> --tpch <sf1> <sf10>
```

## Profiles (samply, 2 kHz, 8 threads, self time, before the change)

No `dhat` or counting-allocator profile was taken; the allocator figures are sample time.

- Q6: Snappy 11.3%, `__ulock_wait2` 10.8%, `libsystem_malloc` 9.9%, `filter_native` 9.6%,
  `get_batch_with_dict` 6.6%, `coerce_i64` 4.3%.
- Q1: checked arithmetic (`fold_narrow` 15.1%, `decimal128` 5.9%, `apply` 5.2%), `update_batch`
  9.6%, string-view group keys (`intern` 6.7%, `vectorized_equal_to` 3.7%, hashing 2.1%),
  Snappy 4.7%, `libsystem_malloc` 4.9%.

No "after" profile was taken.

`pushdown_rows_pruned=0` is intended, not a fault: `StaticRowFilters` leaves these predicates above
the reader because filtering inside it measured slower
(`../late-materialisation-2026-12-10.md`). Row groups and pages prune nothing here because
`l_shipdate` is not clustered.

What is left is structural: Blood decodes and aggregates one row group per worker into its own
state. burrmill decodes every row into Arrow arrays (`DECIMAL(15,2)` as 128-bit), filters, then
aggregates through generic group keys.

## Parity

`parity.txt`: 52 runs identical to DuckDB, covering Q1 and Q6 on SF1 and SF10 at 1 and 8 threads and
on hostile tables (empty, one row, NULLs, all NULL, skewed, many groups, long keys, DECIMAL and
int64 limits, NaN and Inf). No wrong answers in the benchmark's own runs either.

- 4 runs differ by 1-2 ulp in `avg(DECIMAL)`, so **bit-for-bit parity does not hold there**. The
  `base` binary gives the same values. In the long-keys case the exact quotient
  373271.76 / 348 = 1072.62 is burrmill's answer; DuckDB prints 1072.6200000000001. The NULLs case
  was not checked against an exact quotient.
- On the DECIMAL-limits table DuckDB's Q1 overflows `DECIMAL(18)` and burrmill answers; the
  reference there is DuckDB with the price widened to `DECIMAL(38,2)`.
- 307 damaged files (truncations and bit flips): no panic or crash. 165 runs ended in an error;
  449 gave an answer that was **not checked** for correctness.

## Outer predicates through views and UNION ALL

`l_orderkey = 12345` over a CTE, and over a CTE of `lineitem UNION ALL lineitem`, reaches every
scan's `predicate` and pruning predicate in `EXPLAIN`. Wrapped or not, burrmill took 0.01 s and
DuckDB 0.03 s (`/usr/bin/time`, median of 5). `CREATE VIEW` is not admitted by the CLI, so stored
views were not tried. No change made.

## Not proven

- Any other host, OS or architecture; x86_64 and Linux keep the system allocator.
- Queries other than Q6 and Q1, and DuckDB's native table.
- A quiet host.
- Memory behaviour under long-lived processes: mimalloc was measured only on one-shot runs, and it
  raises peak RSS.
- No Miri, sanitizer or fuzz run: no `unsafe` and no parser code was added. mimalloc is C.
- PGO was not tried. `panic = "abort"` was not used: the engine relies on `catch_unwind`.
- Open PR #690 adds mimalloc for static musl builds and will meet this one in
  `crates/burrmill-cli`.
