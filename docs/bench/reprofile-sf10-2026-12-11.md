# Q21 and the worst SF10 ratios, re-profiled on current main (2026-12-11)

Docs only, no code change. Main at `57a01d4` (after #577, #578, #579, #574, #554, #585). Host pepe-thinkpad, 32 cores, shared:
**load1 was 4.1 to 11.8 during the sweep and 8.1 to 11.1 during the profiles**, so every time is noisy.
Burrmill and DuckDB 2.0.1 (CLI, same session) read the same SF10 Parquet from tpchgen-cli, 8 threads, 2 GiB budget.

## Commands

```
cargo build --release --locked -p burrmill-bench
# 7 passes over all 22 queries, one run per engine per query per pass (docs/bench/reprofile-sf10-2026-12-11/passes/passN.txt)
DIR=~/burrmill-orchestra/data/tpch/sf10 THREADS=8 RUNS=1 BUDGET=2147483648 DUCKDB=~/burrmill-orchestra/bin/duckdb-2.0.1/duckdb burrmill-bench tpch
python3 -I aggregate.py .                       # best of 7 per engine -> summary-table.md
# EXPLAIN ANALYZE of Q21 and the worst ratios, Burrmill alone, best of 3 (explain-analyze.txt)
DIR=... THREADS=8 RUNS=3 BUDGET=2147483648 QUERIES=21,6,1,7,19,10,9 ENGINE=burrmill ANALYZE=1 burrmill-bench tpch
python3 -I top-operators.py explain-analyze.txt  # top-operators.md
python3 -I cpu.py <q> <runs>                     # process CPU, cpu-time.txt
```

All files are in `docs/bench/reprofile-sf10-2026-12-11/`. Every number below is from them.
Method caveat: the harness times DuckDB and then Burrmill inside each query of a pass, so the order inside a pair is
fixed (DuckDB first); the pairs are interleaved across the seven passes, not alternated within one. All 22 answers were
`same` as DuckDB's in all 7 passes.

## Ratios (measured, best of 7 per engine)

Burrmill ms / DuckDB ms. "Pool peak" is the most of the 2,048 MiB pool Burrmill held, over the 7 passes. Load1 per pass
(before to after): 4.10 to 7.59, 7.59 to 10.72, 10.72 to 11.67, 11.67 to 11.23, 11.23 to 10.90, 10.90 to 11.79, 11.79 to 11.13.

| Q | DuckDB best | Burrmill best | ratio | Burrmill min-max | DuckDB min-max | pool peak MiB | why it is here |
|---|---:|---:|---:|---|---|---:|---|
| 6 | 152 | 236 | 1.55x | 236-410 | 152-257 | 0 | worst 1 |
| 1 | 405 | 617 | 1.52x | 617-951 | 405-604 | 11 | worst 2 |
| 7 | 394 | 575 | 1.46x | 575-904 | 394-572 | 62 | worst 3, asked |
| 19 | 295 | 429 | 1.45x | 429-643 | 295-442 | 4 | worst 4, asked |
| 21 | 831 | 1,168 | 1.41x | 1,168-2,049 | 831-1,338 | 1,669 | worst 5, asked |
| 10 | 398 | 551 | 1.38x | 551-642 | 398-441 | 324 | worst 6, asked |
| 9 | 743 | 1,014 | 1.36x | 1,014-1,126 | 743-1,184 | 1,257 | worst 7, profiled as well |

The full 22-row table (medians, pool peaks, pairs where Burrmill's time was the lower one) is `summary-table.md`.
Q2, Q11, Q13 and Q16 are the queries where Burrmill's time was the lower one in all 7 pairs; Q14 3 of 7.

## Did the recent PRs hold? (measured, against each PR's own figures)

| PR | its figure | now | verdict |
|---|---|---|---|
| #577 Q21 | 1,126 to 1,631 ms; target under 1,200; `RunningGroupsExec` `elapsed_compute` summed 3.52 s | best of 7 **1,168**, median 1,215, worst 2,049; best of 3 in the profile run 1,137; the two operators sum 1.84 + 1.77 = **3.61 s** | held on the best (32 ms under the target), not on the median (1,215). DuckDB 831 best in this run, inside the 0.7 to 1.0 s range |
| #578 Q6 | 214 to 229 ms | best of 7 236, best of 3 213 | level, within the noise at this load |
| #579 Q1 | 557 to 582 ms | best of 7 617, best of 3 546 | level, same noise; the two runs disagree by 71 ms |
| #574 Q19 | process CPU 3.07 to 3.60 s per run | 2.79 s per run (`cpu-time.txt`) | held |
| #554 Q8 | pool peak 51 MiB | 51 MiB in 6 of 7 passes, 61 in one | held |

The one pair of six that went the other way in #577 is not settled by this either: in all 7 pairs DuckDB's time was the lower one on Q21, and
Burrmill's own spread is 1,168 to 2,049 ms, which is the load.

## Q21: where the time is

Process CPU is **8.73 s per run** (`cpu-time.txt`, 1.1 s of wall at about 7.7 cores, so the query is CPU-bound, not waiting). Operator times below are
`elapsed_compute` summed over the 8 partitions (CPU, not wall), scans are `time_elapsed_processing`; pool peak 1,669 MiB, spill 0.

| operator | s | rows |
|---|---:|---|
| `RunningGroupsExec` min/max suppkey per orderkey, `l3` side (anti join) | 1.84 | 13.75 M groups |
| `RunningGroupsExec`, `l2` side (semi join) | 1.77 | 15.00 M groups |
| `lineitem` scan 1, 4 columns, under `l_receiptdate > l_commitdate` | 1.18 | 59.99 M read, 37.93 M kept |
| `HashJoinExec` RightSemi, build 15.00 M rows (887 MB) | 1.16 (build 1.02) | 734.5 K probe |
| `lineitem` scan 3, same 4 columns plus dynamic filters | 1.10 | 59.99 M read |
| `lineitem` scan 2, 2 columns | 0.90 | 59.99 M read |
| `HashJoinExec` RightAnti, build 13.75 M rows (587 MB) | 0.82 (build 0.67) | 707.6 K probe |
| `HashJoinExec` Inner with `orders`, build 7.31 M | 0.32 | |
| the two `FilterExec` on `l_receiptdate > l_commitdate` | 0.15 + 0.15 | |

**Top cost: the two min/max builds.** The two `RunningGroupsExec` (3.61 s) and the two hash builds that take their output (1.02 + 0.67 = 1.69 s) come to 5.3 s of
the 8.73 s. They hold 13.75 M and 15.00 M groups, and the joins only look up **707.6 K and 734.5 K** keys in them (the probe sides), about 5% of the groups.

**Can the third `lineitem` scan prune more in the reader? Not by statistics (measured).** Scan 3 carries the dynamic filters from the supplier join
(`l_suppkey` 74 to 99,981 and a hash lookup) and from both order builds (`l_orderkey` ranges of about 1 to 60,000,000 per partition and a hash lookup),
and still reads everything: `row_groups_pruned_statistics` 528 of 528 matched, `row_groups_pruned_dynamic_filter` 0, `page_index_pages_pruned` 3.17 K of 3.17 K matched,
`pushdown_rows_pruned` 0, 59.99 M rows out of the reader, of which the supplier join keeps 1.52 M (probe hit rate 4.01%) and the final join 734.5 K. The key ranges span the whole
column in every row group, so min/max cannot skip one. What is left is a row-level filter on `l_suppkey` in the reader (keep 4%, decode the other three columns for those rows),
which is the single-pass reader filter #580 found slower for static predicates; nobody has timed it with the dynamic hash lookup, and I did not.
Scans 1 and 3 read the same four columns under the same date predicate (1.18 s and 1.10 s), and `orders` is cheap (scan 0.18 s processing, 15.00 M rows in, 7.31 M out).

## The others: top operator in each (measured; `top-operators.md`)

Process CPU per run in brackets; the same column notes apply (scan = `time_elapsed_processing` summed over partitions, so it includes decode and the reader's filter).

| Q | top cost | next | reading |
|---|---|---|---|
| 6 (1.70 s CPU) | `lineitem` scan 1.02 s, 59.99 M rows, row filter off (`pushdown_rows_pruned` 0) | `ProgressiveFilterExec` 0.37 s (1.14 M kept) | decode of the four columns is 60% of CPU |
| 1 (4.83 s) | `AggregateExec` Partial 1.82 s, 59.14 M rows into 4 groups | scan 1.51 s; `FilterExec` 0.33 s and `ProjectionExec` 0.31 s on 59.14 M rows | aggregate and scan about equal; filter plus projection add 13% |
| 7 (3.40 s) | `lineitem` scan **2.75 s**, row filter on: 59.87 M of 59.99 M rows pruned, 117.0 K out; `row_pushdown_eval_time` only 0.32 s | `orders` scan 0.65 s (13.79 M pruned, 1.21 M out) | 81% of CPU is one scan that keeps 0.2% of its rows; the reader decodes the filter columns for all 60 M rows (`predicate_cache_inner_records` 77.7 M) |
| 19 (2.79 s) | `lineitem` scan **2.66 s**, 59.98 M of 59.99 M pruned, 3.05 K out; `row_pushdown_eval_time` 0.30 s | `part` scan 0.05 s | 95% of CPU in one scan that keeps 0.005% of its rows; 8.50 K dictionary batches answered per entry (#574), 0 of 3.17 K pages pruned |
| 10 (4.34 s) | `lineitem` scan 1.52 s, 59.99 M rows out | `HashJoinExec` 0.53 s (build 573.2 K), `FilterExec` 0.36 s (14.81 M kept, `l_returnflag`), `orders` scan 0.33 s, Partial aggregate 0.27 s, `customer` scan 0.26 s | no single join dominates; the scan and the filter above it do |
| 9 (7.34 s) | `lineitem` scan 2.64 s, 59.99 M rows | `HashJoinExec` builds 15.00 M rows 1.07 s (build 0.81), 8.00 M rows 0.89 s (build 0.46), and the `part` join (3.0 MB build, 108.8 K rows) whose probe of `lineitem` takes 1.03 s | scan, then two large builds; pool peak 1,257 MiB |

For Q7 and Q19 the gap between `processing` (2.75 s, 2.66 s) and `row_pushdown_eval_time` (0.32 s, 0.30 s) is about 2.4 s each. It is time in the reader that is not
the predicate itself, most likely decoding the filter columns' pages (inferred, not sampled; `docs/bench/gdb-sample.sh` would confirm it).

## Code briefs (guesses at fixes, none tried; savings are inferred from the CPU figures above)

1. **Q21: build the min/max only for the keys the join will ask about.** The two `RunningGroupsExec` builds (3.61 s) and their hash builds (1.69 s) cover 13.75 M and 15.00 M orderkeys, and the joins probe 707.6 K and 734.5 K. A plan rule for the "exists / not exists with a different supplier" shape could build a hash set from the already-filtered `l1 x orders x supplier` rows (734.5 K) first and feed it to the `l2` and `l3` scans as a pushed filter, so the min/max runs over about 5% of the groups. This changes the join order, so check Q4, Q20 and Q22 for the same shape and keep the answers the same as DuckDB's at SF1 and SF10. Target: most of 5.3 s of 8.73 s CPU.
2. **Q21: do not decode `lineitem` three times.** Scans 1 and 3 read `l_orderkey, l_suppkey, l_commitdate, l_receiptdate` under the same predicate, 1.18 s and 1.10 s of scan plus two `FilterExec` of 0.15 s each. One scan feeding both consumers (a shared, buffered or re-readable stream) would save about one scan (about 1.3 s of CPU, 15%); it needs the memory accounted in the pool (pool peak is already 1,669 of 2,048 MiB), so measure the buffer first.
3. **Q7 and Q19: find what the reader spends beyond the predicate.** 2.4 s of CPU in each query is in the reader beyond `row_pushdown_eval_time`, on a scan that keeps 0.2% and 0.005% of rows. Sample it (`docs/bench/gdb-sample.sh` on a `line-tables-only` build) and see whether it is page decompression and decoding of the filter columns for all 60 M rows; if so, try ordering conjuncts by the footer's selectivity so that the most selective column decodes first and the others decode for the survivors only. #580's single-pass filter is not this: that merged predicates, this reorders them. Page-index pruning is already 0 of 3.17 K here, so it needs row-level work.
4. **Q1: fuse the filter and projection into the partial aggregate.** `FilterExec` (0.33 s) and `ProjectionExec` (0.31 s) materialise 59.14 M rows before `AggregateExec` Partial (1.82 s). The filter keeps 98.59% of the rows and writes 5.3 GB of batches, the projection (the shared `checked_mul(l_extendedprice, 1 - l_discount)` and the passed-through columns) writes 6.2 GB more. Passing the filter to the aggregate as a selection and computing the shared product inside it would remove those two operators, 0.64 s of 4.83 s (13%) of CPU plus the copies. Check the checked-sum slot path (#579) still applies.
5. **Q9 and Q10: the scan decode is the top cost; cut it before the joins.** `lineitem` is 2.64 s of Q9's 7.34 s CPU and 1.52 s of Q10's 4.34 s, with 59.99 M rows out of both and the row filter off. Per-column decode time (decimal columns against the key columns) is not in `EXPLAIN ANALYZE`; add it to the scan metrics first, then see which column dominates. For Q9 the 15.00 M-row and 8.00 M-row builds (1.07 s and 0.89 s) are the next target after the scan.
