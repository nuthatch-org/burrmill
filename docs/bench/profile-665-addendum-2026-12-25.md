# Profile addendum for #665: per-query DuckDB times, largest losses, change since 12-11 (2026-12-25)

No engine code changed. This adds to [#675](https://github.com/nuthatch-org/burrmill/pull/675)
(`profile-2026-12-23.md`, at `691f41bf`), which has the first CPU and heap profile for #665. It
does three things that report does not: compares with
[`reprofile-sf10-2026-12-11.md`](reprofile-sf10-2026-12-11.md), puts DuckDB 2.0.1's time beside each
query, and profiles the ClickBench queries with the largest absolute losses. Raw output and the two
new scripts are in [`profile-665-addendum-2026-12-25/`](profile-665-addendum-2026-12-25/).

**Merge #675 first.** `run.py`, `report.py`, `sampler.c` and `dhat.patch` are its files.

## Setup

| | |
| --- | --- |
| Commit | `d725a7a0` (main; one engine change, #682, since #675's `691f41bf`) |
| Binaries | `burrmill` CLI and `burrmill-bench`, `--release`, `CARGO_PROFILE_RELEASE_DEBUG=1`; rustc 1.95.0, gcc 14.2.0 |
| Machine | Intel Core i9-13980HX (32 logical CPUs), 62 GiB, Debian, Linux 6.12.94; the job's cgroup allows 8 CPUs and 12 GiB |
| DuckDB | 2.0.1 CLI (`8d78114e90`) |
| Data | TPC-H SF10 from `tpchgen-cli` (Snappy); ClickBench `hits.parquet` (14.8 GB, about 100 M rows) |

**Load (1 minute), shared machine:** SF10 timings 6.7 to 10.3; ClickBench timings 10.3 to 20.3;
TPC-H CPU samples 12.3 to 13.1; ClickBench CPU samples 4.7 to 7.3. Load changes CPU seconds a lot
on this host: the same ClickBench sample run took 770 CPU s at load 22 and 405 CPU s at load 5 to 7.
Compare shares and ratios, not CPU seconds across runs.

`perf` (and so `samply`) is still refused (`kernel.perf_event_paranoid=3`), so CPU figures are
self time from #675's preloaded sampler, without call stacks.

## Top 3 hot functions

Full-size data, one CLI process per query, 8 threads, 32 GiB. DuckDB times are the best of 3
(ClickBench) or of 7 (TPC-H) from the timing runs below, for the queries that put the most samples
in the function. Burrmill / DuckDB, ms.

### All of TPC-H SF10: 10,411 samples, 104.1 CPU s

| # | Function | Share | Mostly from | Their times |
| --- | --- | ---: | --- | --- |
| 1 | `snap::decompress::Decoder::decompress` | 18.5% | H9 11%, H8 10%, H17 8% | H9 910/713, H8 494/456, H17 414/348 |
| 2 | glibc `__memset_avx2_unaligned_erms` | 12.1% | H9 15%, H5 13%, H21 9% | H9 910/713, H5 416/365, H21 685/848 |
| 3 | `parquet::encodings::rle::RleDecoder::get_batch_with_dict` | 9.5% | H9 13%, H21 11%, H5 8% | H9 910/713, H21 685/848, H5 416/365 |

At load 22 to 23 the first three were the same, with `JoinHashMapU32::update_from_iter` (8.68%)
just behind the third (8.74%). Third place is not stable, as #675 found.

### All of ClickBench: 40,476 samples, 404.8 CPU s

| # | Function | Share | Mostly from | Their times |
| --- | --- | ---: | --- | --- |
| 1 | `snap::decompress::Decoder::decompress` | 13.3% | C24 21%, C23 16% | C24 7034/1809, C23 5269/2336 |
| 2 | `regex_automata` `BoundedBacktracker::search_imp` | 10.2% | C29 100% | C29 14636/9995 |
| 3 | `core::str::converts::from_utf8` | 9.3% | C23 36%, C22 7%, C24 7% | C23 5269/2336, C22 1954/1416, C24 7034/1809 |

### The ten ClickBench queries with the largest absolute losses: 27,023 samples, 270.2 CPU s

C24, C29, C30, C23, C34, C33, C35, C28, C18, C36.

| # | Function | Share | Mostly from |
| --- | --- | ---: | --- |
| 1 | `BoundedBacktracker::search_imp` | 15.3% | C29 100% |
| 2 | `snap::decompress::Decoder::decompress` | 13.4% | C24 31%, C23 24%, C28, C35, C34 11% each |
| 3 | `core::str::converts::from_utf8` | 8.5% | C23 59%, C24 11% |

## Largest absolute losses

Wall time of the whole process, best of 3, the two engines run one after the other for each query
with the order swapped in pass 2. Answers were not compared here (`clickbench.md` does that).
Burrmill's budget is 32 GiB, as in #675. The full table is `raw/clickbench-table.md`.

| Q | Burrmill ms | DuckDB ms | Loss ms | Ratio | Top self-time functions of the query (share of its samples) |
| --- | ---: | ---: | ---: | ---: | --- |
| C24 | 7034 | 1809 | 5225 | 3.89x | Snappy 38%, `read` system time 23%, `memset` 14% |
| C29 | 14636 | 9995 | 4641 | 1.46x | see note |
| C30 | 3110 | 166 | 2944 | 18.73x | `try_binary_no_nulls` 61%, checked sum `Single::update_batch` 16%, `try_unary` 10% |
| C23 | 5269 | 2336 | 2933 | 2.26x | `from_utf8` 45%, Snappy 30% |
| C34 | 4389 | 2507 | 1882 | 1.75x | `memmove` 19%, Snappy 15%, `ArrowBytesViewMap::insert_if_new` 15% |
| C33 | 4223 | 2655 | 1568 | 1.59x | `reserve_rehash` 14%, `GroupValuesColumn::intern` 13% |
| C35 | 4098 | 2751 | 1347 | 1.49x | `memmove` 19%, Snappy 15%, `insert_if_new` 15% |
| C28 | 2114 | 1104 | 1010 | 1.91x | Snappy 30%, `memmove` 10% |
| C18 | 1807 | 1055 | 752 | 1.71x | `GroupValuesColumn::intern` 23%, `from_utf8` 10% |
| C36 | 1158 | 424 | 734 | 2.73x | `PrimitiveGroupValueBuilder::vectorized_equal_to` 32%, `GroupValuesColumn::intern` 24% |

C29's loss is not settled: 4,641 ms here, and 307 ms (16,794 against 16,487) in an earlier set at
load 12 to 32 (`raw/clickbench-table-loaded.md`). It is the largest user of the regex engine
(`search_imp`, `hybrid::search::find_fwd`), but that is not the same as the largest loss.
The other nine are the earlier set's top nine.

## Top 3 allocation sites (`dhat`, at `d725a7a0`)

Bytes requested over the whole process, not live bytes. Site naming is `report.py`'s.

### TPC-H SF10: 185.3 GB in 41.5 M blocks

| # | Site | Share of bytes | Blocks | Mostly from | Their times |
| --- | --- | ---: | ---: | --- | --- |
| 1 | `parquet` `GenericRecordReader::read_one_batch` (`record_reader/mod.rs:297`) | 18.4% | 580,368 | H9 11%, H21 8% | H9 910/713, H21 685/848 |
| 2 | `parquet` `decode_page` (`serialized_reader.rs:447`) | 13.4% | 339,542 | H9 9%, H8 9% | H9 910/713, H8 494/456 |
| 3 | `PrimitiveArray::unary` (`primitive_array.rs:920`) | 12.7% | 184,758 | H1 16%, H9 13% | H1 503/350, H9 910/713 |

The total, the block count and these three sites with their shares are the same as #675's, so #682
did not move them. By block count, `duck_substr` (H22, 113/105 ms) is still first: 29.5% over two
lines.

### ClickBench losses without C29, first 10 M rows: 42.7 GB in 4.3 M blocks

| # | Site | Share of bytes | Blocks | Mostly from |
| --- | --- | ---: | ---: | --- |
| 1 | `parquet` `decode_page` | 18.9% | 16,612 | C24 42%, C23 23% |
| 2 | `PrimitiveArray::try_unary` (`primitive_array.rs:995`) | 17.6% | 113,763 | C30 96% |
| 3 | `GenericByteBuilder::with_capacity` (`generic_bytes_builder.rs:53`) | 8.1% | 15,765 | C28 36%, C35 28%, C34 28% |

These are 10 M-row figures (`dhat` is too slow at full size). C29 was not heap-profiled again:
#675's 100 k-row run has `GenericByteBuilder::with_capacity` 17.1%, `RegexpReplace::invoke_with_args`
11.8% and `MinMaxBytesState::update_batch` 7.2%.

## What changed since 2026-12-11

Same harness, budget (2 GiB), threads and query list as that report, best of 7; then `57a01d4`, now
`d725a7a0`. All 22 answers were `same` as DuckDB's in all 7 passes. Load was 4.1 to 11.8 then and
6.7 to 10.3 now. CPU is process CPU per run, Burrmill alone.

| Q | Burrmill ms, then → now | DuckDB ms, then → now | Ratio, then → now | CPU s, then → now |
| --- | --- | --- | --- | --- |
| 21 | 1168 → 685 | 831 → 848 | 1.41x → **0.81x** | 8.73 → 4.46 |
| 1 | 617 → 503 | 405 → 350 | 1.52x → 1.44x | 4.83 → 4.23 |
| 6 | 236 → 203 | 152 → 152 | 1.55x → 1.34x | 1.70 → 1.50 |
| 7 | 575 → 529 | 394 → 363 | 1.46x → 1.46x | 3.40 → 3.26 |
| 19 | 429 → 321 | 295 → 257 | 1.45x → 1.25x | 2.79 → 2.79 |
| 10 | 551 → 529 | 398 → 368 | 1.38x → 1.44x | 4.34 → 4.24 |
| 9 | 1014 → 910 | 743 → 713 | 1.36x → 1.28x | 7.34 → 7.42 |

The worst ratios are now Q7 1.46x, Q10 1.44x, Q1 1.44x, Q6 1.34x and Q3 1.30x. For Q19 and Q1,
DuckDB got faster too, so wall times alone overstate the change.

That report's five code briefs (which PR did what is inferred from the plans and PR titles; no PR
was A/B tested):

| Brief | Now |
| --- | --- |
| 1. Q21: build only for the keys asked about | Done (#602). `RunningGroupsExec` is gone from the plan; `LeftSemi` builds on 734.5 K rows and `LeftAnti` on 707.6 K, not 15.00 M and 13.75 M. Pool peak 1,669 → 809 MiB |
| 2. Q21: do not decode `lineitem` three times | Done (#612). `SharedScanExec` is in the plan; its two identical scan lines in `top-operators` are one scan printed under each reader (inferred) |
| 3. Q7, Q19: what the reader spends beyond the predicate | **Open.** `lineitem` scan 2.75 → 2.53 s and 2.66 → 2.47 s, of which `row_pushdown_eval_time` is 0.28 and 0.26 s: still over 2 s unexplained in each |
| 4. Q1: fuse filter and projection into the partial aggregate | Done (#604). `FusedPartialExec` 2.10 s, against 2.46 s for the three operators before |
| 5. Q9, Q10: per-column decode time | Metrics added (#607). The scan is still the top operator: Q9 2.59 s, Q10 1.36 s |

## Found on the way

`burrmill q` refuses TPC-H Q21 at SF10 with `--memory 2147483648`: `HashJoinInput` allocations
cannot spill and the CLI sets no spill directory. The harness, which does, answers it at 2 GiB with
a pool peak of 809 MiB. Seen once at this commit; cause not investigated.

## Reproduce

Follow #675's "Reproduce" section for the data, binaries and sampler, then:

```sh
# SF10, 7 passes; leave QUERIES unset, the harness reads it as a list of query numbers
mkdir -p $SCRATCH/tpch/passes
for p in 1 2 3 4 5 6 7; do
  (echo "load1 before: $(cut -d' ' -f1 /proc/loadavg)"
   DIR=$TPCH THREADS=8 RUNS=1 BUDGET=2147483648 burrmill-bench tpch
   echo "load1 after: $(cut -d' ' -f1 /proc/loadavg)") > $SCRATCH/tpch/passes/pass$p.txt
done
python3 -I docs/bench/reprofile-sf10-2026-12-11/aggregate.py $SCRATCH/tpch
# cpu.py and top-operators.py: as in that report, with BENCH=<path to burrmill-bench>

# ClickBench pairs
for p in 1 2 3; do modes="duckdb time"; [ $p = 2 ] && modes="time duckdb"
  for q in $(seq 1 43); do for m in $modes; do
    ONLY=$q python3 -I docs/bench/profile-665/run.py clickbench $m $SCRATCH/cbt/p$p/q$q
  done; done
done
python3 -I docs/bench/profile-665-addendum-2026-12-25/pairs.py $SCRATCH/cbt

# Per-query top functions (perquery.py imports report.py, so copy them into one directory)
cp docs/bench/profile-665/report.py docs/bench/profile-665-addendum-2026-12-25/perquery.py $SCRATCH/
python3 -I $SCRATCH/perquery.py $SCRATCH/cpu
```

The ten-query and nine-query figures are `report.py cpu` and `report.py dhat` over a directory
holding only those queries' files.
