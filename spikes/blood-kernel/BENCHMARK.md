# Blood columnar kernel spike: correctness, then speed

Every number here comes from a run recorded in `receipts/`. Anything not measured says
UNVERIFIED or "not measured".

## Correctness parity

**DuckDB differential: 627/627 passed; property/fuzz: 10000/10000 passed**

Oracle: DuckDB v2.0.1 (8d78114e90), `threads=1`. Comparison is value by value on canonical
sorted rows: decimals as scaled integers with their scale checked, doubles bit for bit (all NaNs
count as one), strings and string keys as hex bytes, NULL distinct from the empty string. No
tolerance anywhere. Receipt: `receipts/parity.json`.

| Category | DuckDB cases | Passed | Of which both refused |
|---|---|---|---|
| 0 TPC-H shaped and predicate boundaries | 51 | 51 | 0 |
| 1 NULLs in filter, value and key columns, all-NULL columns | 36 | 36 | 0 |
| 2 Zero, one and two rows, empty result, batch and row-group boundaries | 99 | 99 | 0 |
| 3 Many distinct keys, one dominant key, long tail | 18 | 18 | 0 |
| 4 int64 limits, sums past int64, f64 extremes, -0.0, NaN, infinities, decimal overflow | 389 | 389 | 14 |
| 5 Empty, long, non-ASCII, separator and number-like strings, NULL strings | 34 | 34 | 0 |
| Total | 627 | 627 | 14 |
| Property/fuzz (seed 20261225) | 10000 | 10000 | 95 |

The fixed cases use seed 20261224. Sums past int64 come out as DuckDB's HUGEINT does. Where
DuckDB refuses a DECIMAL(18) multiplication that overflows, the kernel exits 2 with an error.

6, damaged input: **1116/1116 refused cleanly** (exit 2, an `error:` line, no output, no trap).
Truncations, bad magic, wrong column and row counts, trailing bytes, random bytes, a missing
file and 300 single-bit flips per file. DuckDB cannot read BKC1, so it is no oracle here. This
covers the kernel's reader, not `bkc-convert`'s handling of damaged Parquet.

On real data the two kernels give the same answer as DuckDB over Parquet on SF1 and SF10, on
every one of the recorded runs. SHA-256 of the canonical rows:

| Data | Q6 (1 row) | Q1 (4 rows) |
|---|---|---|
| SF1, 6,001,215 rows | `f4a6e0e8bee7c381` | `455b1f325f55ae20` |
| SF10, 59,986,052 rows | `d644cf8b3157b841` | `1b642725ff07d444` |

One thing the differential caught in the kernel while it was written: DuckDB 2.0.1 computes
Q1's averages two ways. `avg(x)` beside `sum(x)` equals the sum as a double over the count;
`avg(l_discount)`, with no sum beside it, equals the sum over count times scale. The kernel and
the twin copy that, which makes them specialised to this query text.

## Reproduce

```sh
cd spikes/blood-kernel
scripts/build.sh                     # Blood kernel, Rust twin, converter, burrmill (release)
python3 harness/differential.py      # parity: about 6 minutes, writes receipts/parity.json
python3 harness/bench.py --sf 1 10   # converts once, then benchmarks, writes receipts/bench-*
vhs demo/blood-kernel.tape           # the clip
```

`DUCKDB`, `TPCH` and `BK_DATA` override the CLI path, the dataset root and where converted files
go. Inputs, with row counts and SHA-256: `receipts/inputs.txt` (16 Parquet files per scale).

## Setup

- CPU: 13th Gen Intel Core i9-13980HX, 32 logical CPUs. The runs were inside a cgroup capped at
  8 CPUs of time (`cpu.max` 800000 100000) and 12 GB (`memory.high`). The result files print 32,
  the affinity count.
- OS: Debian 13, kernel 6.12.94.
- `rustc 1.95.0 (59807616e 2026-04-14)`; `blood 0.0.22 (#22a8a91f, store vintage #97d9c993)`,
  release tag v0.0.22, at `$HOME/.blood/bin/blood`, already installed; no fork or patch used.
- burrmill: commit `691f41b` (`origin/main`), `cargo build --release --locked`.
- Twin and converter: `--release`, thin LTO, one codegen unit, overflow checks on.
  Blood: `blood build --release`, which keeps overflow checks.
- The host is shared. One-minute load: SF1 15.5 before, 9.7 after; SF10 9.7 before, 8.6 after.

**Input handling differs.** Blood and the twin read a BKC1 file converted ahead of time, holding
only the query's columns, and verify its checksum on every run. "duckdb parquet" and burrmill
decode the 16 Parquet files. "duckdb native" reads a DuckDB database loaded ahead of time.
Conversion is in no timing (SF10: 17.6 s for Q6's file, 13.6 s for Q1's, 4.4 s for DuckDB's).

Each timing is a whole fresh process, ten per cell, engines taking turns. Cold: the input files
are dropped from the page cache first with `posix_fadvise` (not a reboot; the binaries stay
cached). Warm: after one unrecorded run. `thr` is the thread setting. Peak RSS is `wait4`'s
`ru_maxrss`. Allocations are counted in the two kernels only.

## Results: SF10 (headline)

```
TPC-H SF10 lineitem, 10 runs each, 13th Gen Intel(R) Core(TM) i9-13980HX, 32 CPUs, load 9.7 before, 8.6 after
RSS below 19 MiB is the harness's own floor.

Q6  answer sha256 d644cf8b3157b841 (1 rows)
engine                 thr     cold ms med (min-max)     warm ms med (min-max)  RSS MiB  exact vs DuckDB
blood kernel             1          3778 (2071-5544)          1651 (1327-2633)     1603  yes
rust twin                1          3930 (2002-4876)          1628 (1474-2715)     1603  yes
duckdb parquet t1        1           1304 (840-2612)           1161 (941-2018)      214  yes
duckdb native t1         1          1574 (1372-2616)            732 (574-1105)      592  yes
burrmill parquet t1      1          3525 (2580-4894)          2068 (1770-2987)       81  yes
duckdb parquet t8        8             719 (687-795)             262 (230-453)      308  yes
duckdb native t8         8             439 (326-611)             187 (142-468)      563  yes
burrmill parquet t8      8             792 (678-971)             368 (277-661)      123  yes
kernel only, data already in memory, 1 thread (median ms, min-max):
  blood kernel         403.1 (341.8-817.2)  allocations in kernel 2, 104 bytes; load+verify 1235
  rust twin            361.9 (296.0-533.5)  allocations in kernel 2, 54 bytes; load+verify 1241
  duckdb table         408.5 (280.0-502.0)  allocations not measured
  burrmill             not measured

Q1  answer sha256 1b642725ff07d444 (4 rows)
engine                 thr     cold ms med (min-max)     warm ms med (min-max)  RSS MiB  exact vs DuckDB
blood kernel             1          5347 (3239-7536)          2786 (2641-3393)     4097  yes
rust twin                1          4417 (2242-4955)          1798 (1753-2226)     2176  yes
duckdb parquet t1        1          2174 (2072-3185)          2263 (2140-2671)      668  yes
duckdb native t1         1          1836 (1531-2242)          1110 (1026-1368)      595  NO, 1 values differ
burrmill parquet t1      1          5339 (4814-7001)          4171 (3891-4501)       82  yes
duckdb parquet t8        8             741 (693-773)             477 (452-503)      779  yes
duckdb native t8         8             440 (348-568)             224 (209-260)      566  NO, 1 values differ
burrmill parquet t8      8            924 (792-1189)             629 (579-743)      124  yes
kernel only, data already in memory, 1 thread (median ms, min-max):
  blood kernel         737.1 (690.3-914.9)  allocations in kernel 22, 268212 bytes; load+verify 2041
  rust twin            537.5 (515.5-876.7)  allocations in kernel 62, 268746 bytes; load+verify 1178
  duckdb table         1727.5 (1681.0-1886.0)  allocations not measured
  burrmill             not measured
```

## Results: SF1

```
TPC-H SF1 lineitem, 10 runs each, 13th Gen Intel(R) Core(TM) i9-13980HX, 32 CPUs, load 15.5 before, 9.7 after
RSS below 19 MiB is the harness's own floor.

Q6  answer sha256 f4a6e0e8bee7c381 (1 rows)
engine                 thr     cold ms med (min-max)     warm ms med (min-max)  RSS MiB  exact vs DuckDB
blood kernel             1             289 (278-392)             116 (109-122)      162  yes
rust twin                1             288 (277-385)             119 (111-136)      162  yes
duckdb parquet t1        1             146 (140-169)             111 (104-143)      125  yes
duckdb native t1         1             143 (134-252)                77 (73-90)       99  yes
burrmill parquet t1      1             312 (286-348)             155 (143-225)       76  yes
duckdb parquet t8        8             146 (137-157)                61 (57-74)      137  yes
duckdb native t8         8               76 (73-128)                46 (40-52)      113  yes
burrmill parquet t8      8             120 (116-124)                52 (48-58)      100  yes
kernel only, data already in memory, 1 thread (median ms, min-max):
  blood kernel         27.5 (26.1-32.3)  allocations in kernel 2, 104 bytes; load+verify 88
  rust twin            25.3 (24.0-26.5)  allocations in kernel 2, 54 bytes; load+verify 88
  duckdb table         19.0 (19.0-19.0)  allocations not measured
  burrmill             not measured

Q1  answer sha256 455b1f325f55ae20 (4 rows)
engine                 thr     cold ms med (min-max)     warm ms med (min-max)  RSS MiB  exact vs DuckDB
blood kernel             1             443 (387-989)             158 (153-172)      220  yes
rust twin                1            450 (392-2767)             147 (139-160)      220  yes
duckdb parquet t1        1             297 (263-456)             254 (245-359)      230  yes
duckdb native t1         1             261 (208-506)             136 (133-141)      112  NO, 1 values differ
burrmill parquet t1      1            689 (599-4756)             392 (378-470)       80  yes
duckdb parquet t8        8             137 (127-170)              103 (96-112)      312  yes
duckdb native t8         8              106 (86-336)               59 (53-134)      137  NO, 1 values differ
burrmill parquet t8      8             161 (143-177)               94 (89-107)      105  yes
kernel only, data already in memory, 1 thread (median ms, min-max):
  blood kernel         62.9 (62.5-76.9)  allocations in kernel 22, 268212 bytes; load+verify 92
  rust twin            54.2 (51.1-56.7)  allocations in kernel 62, 268687 bytes; load+verify 91
  duckdb table         208.0 (172.0-268.0)  allocations not measured
  burrmill             not measured
```

"exact" counts values that differ from DuckDB over Parquet with one thread. The one differing
value on DuckDB's own native table is Q1's `avg_disc` for one group, in the last bit
(0.04999658605370408 against 0.049996586053704085 on SF1): DuckDB disagreeing with itself
between storage formats.

## Blood or redesign?

The twin is the same file, layout, algorithm, checks and checksum in Rust, so it isolates the
language and compiler.

| Kernel only, warm, 1 thread, median ms | Blood | Rust twin | Blood / Rust |
|---|---|---|---|
| Q6 SF1 | 27.5 | 25.3 | 1.09 |
| Q1 SF1 | 62.9 | 54.2 | 1.16 |
| Q6 SF10 | 403.1 | 361.9 | 1.11 |
| Q1 SF10 | 737.1 | 537.5 | 1.37 |

- **Language: no gain measured.** Blood's kernel is 9% to 37% slower than the twin's. Why the
  gap is widest for Q1 at SF10 is UNVERIFIED. Whole-process warm times are close except Q1 SF10
  (2786 against 1798 ms), where loading differs too (2041 against 1178 ms, below). Blood made
  fewer allocations in Q1 (22 against 62); that did not make it faster.
- **Redesign: where any lead comes from.** The kernels hard-code the constants, parse and plan
  no SQL, know their columns, use a 66,049-slot array for Q1's groups and read values straight
  from a raw buffer. Against burrmill's one-thread run that wins at SF1 and on warm Q1 at SF10,
  but the two read different files, so this is not an engine comparison.
- **The redesign does not beat DuckDB end to end at SF10.** One thread, warm: Q6 1651 ms
  against 1161 (Parquet) and 732 (native); Q1 2786 against 2263 and 1110. Most of the kernels'
  time there is reading and checksumming 1.6 to 2.3 GB of uncompressed data.
- **DuckDB table, kernel only**, is a `CREATE TABLE` in memory with `.timer`. At SF10 it ties
  on Q6 (408 ms) and is 2.3 times slower than Blood on Q1 (1728 ms). DuckDB's native file runs
  the whole Q1 process in 1110 ms, so that in-memory figure is not DuckDB at its best. Cause
  UNVERIFIED. Do not quote it as "faster than DuckDB".
- With 8 threads, DuckDB and burrmill are 4 to 9 times faster than the kernels on SF10 warm.
  The kernels have no threaded version.

## Where burrmill differs from DuckDB

The same fixed cases ran through `burrmill` (one thread): **523/627** match. These do not affect
the Blood result. Nothing under `crates/` was changed. Full list: `receipts/parity.json`.

| Kind | Cases |
|---|---|
| Double sums and averages differing by rounding (relative 1e-9 or less) | 70 |
| Sign of zero only | 2 |
| Answers where DuckDB refuses a DECIMAL(18) overflow | 14 |
| Wrong values: grouped `min`/`max` over doubles with NaN or infinity | 18 |

The last row is a bug in burrmill at `691f41b`, confirmed by hand over a Parquet file:

| Group's values | burrmill min, max | DuckDB min, max |
|---|---|---|
| inf, inf | 1.7976931348623157e308, inf | inf, inf |
| NaN, 0.0 | 0.0, 0.0 | 0.0, NaN |
| -inf, NaN | NaN, NaN | -inf, NaN |

## Blood toolchain notes

No compiler or standard library blocker, so no patch to `cargopete/blood` is needed. Two things
worth knowing:

- No 128-bit integer: `blood/src/sum.blood` carries DuckDB's HUGEINT sums in two words.
- `std.sys.Fs.read` of a file just over 2 GiB nearly doubles peak memory: maximum RSS was
  2080 MiB for a 2,147,000,000 byte file and 4129 MiB for 2,148,000,000 bytes (`truncate -s N f`,
  then `burrmill-blood q6 f`, which reads the file and rejects its magic). The likely cause is
  Linux's 0x7ffff000 byte limit per `read` followed by buffer growth: inferred, not checked in
  the library source. Q1's SF10 file is 2.28 GB, hence 4097 MiB against the twin's 2176.

## What isn't proven

- One shared, busy machine, one dataset shape (TPC-H `lineitem`), two queries, ten runs.
- Blood is pre-alpha; one compiler version and one build mode were tried (no PGO or LTO).
- No multi-threaded Blood kernel; no SIMD written by hand in either kernel.
- Cold is page-cache eviction only, and whether every page left the cache is UNVERIFIED.
- Exactness is shown for the cases run, not for all inputs. Q1's and Q6's averages and overflow
  rules were matched to DuckDB 2.0.1 only, and an average of a sum past 64 bits is refused.
- Double sums match DuckDB with one thread in row order; other orders give other last bits.
- Nothing here says Blood could carry SQL parsing, planning, spilling or concurrency.

## Demo

`demo/blood-kernel-demo.mp4` (1280x720, 24.6 s) and `.gif`. Versions and both Q6 answers run
live; the parity and benchmark screens print the recorded receipts and say so.
