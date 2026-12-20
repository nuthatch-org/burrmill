# Q7 at SF10: is orders x lineitem built on the wrong side? (not a plan change)

The brief was that after #554 and #567, Q7 still builds `orders` x `lineitem` on the side DuckDB
does not, and that cardinality could not see the nation `IN` filter through `supplier`'s
`s_nationkey`, so letting it see that would flip the build side. Measured 2026-12-10 on 4a7a7ea
(origin/main), SF10 Parquet from `tpchgen-cli` (16 parts per table), 8 threads, 2 GiB budget,
the host shared and busy (1-minute load 9.1 to 10.1, below).

**Result: DuckDB does build the other side, but building Burrmill's join there is slower and holds
twice the memory, so no estimator change would help Q7. Nothing under `crates/` changed.**

## What each engine builds

`EXPLAIN ANALYZE` of the join on `o_orderkey = l_orderkey`
(`DIR=~/burrmill-orchestra/data/tpch/sf10 QUERIES=7 RUNS=1 ENGINE=burrmill ANALYZE=1 burrmill-bench tpch`,
raw in `q7-build-side-2026-12-10/`):

| | build side | build rows | build_mem_used | join elapsed_compute | rows out |
|---|---|---:|---:|---:|---:|
| Burrmill, main | `orders` (cut by the customer join's filter) | 1.21M | 52.4 MB | 45.02 ms | 117.0K |
| Burrmill, forced to build on `lineitem` x `supplier`, partitioned | `lineitem` x `supplier` | 1.46M | 106.4 MB | 431.61 ms | 1.46M |
| Burrmill, forced, collected | same | 1.46M | 106.4 MB | 480.49 ms | 1.46M |
| DuckDB 2.0.1 (`EXPLAIN ANALYZE` on the CLI, 8 threads) | `lineitem` x `supplier`, 1,460,257 rows | | | | 117,014 |

DuckDB builds on the 1.46M `lineitem` rows of the two nations' suppliers and probes `orders`; the
same 1,460,257 rows reach Burrmill's forced plan.

## Is the transitive filter the reason? No.

Main already sees the filter's effect at run time (the dynamic filters on `supplier` and on
`customer` carry `s_nationkey IN (6, 7)` and `c_nationkey IN (6, 7)`), and the planner's two
sides are close once it is seen. Worked from the footers: two years of `l_shipdate` is 29% of
`lineitem`'s 60M rows, 17.4M, and the two nations are 2 of 25 for `supplier`, so about 1.4M, which
is DuckDB's 1.46M; `orders` cut through `customer`'s `c_nationkey` the same way is 15M x 2/25 =
1.2M, which is the 1.21M Burrmill builds. That is a ratio of about 1.2 against `MARGIN`'s 4 in
`buildside.rs`, so propagating the nation filter down through `supplier` and `customer` gives
estimates that agree with what the engine reads and leave the side as it is (inferred from the
figures above; the propagation was not implemented). The 117K rows out are
the join of the two filtered sides; neither side alone is that small before the join.

## Timings, forced swap against main

Same session, three interleaved rounds of `RUNS=5` (best of five printed, ms, peak RSS MiB), one
process each; 1-minute load next to each. **Noisy: load1 was above 2 throughout.**

| round | main (load1) | forced, partitioned | forced, collected |
|---|---|---|---|
| 1 | 848 / 407 MiB (9.27) | 916 / 610 (9.09) | 965 / 667 (9.24) |
| 2 | 856 / 405 (9.46) | 598 / 609 (9.51) | 625 / 682 (9.87) |
| 3 | 555 / 419 (9.87) | 607 / 618 (9.88) | 632 / 667 (10.05) |

Best of the three rounds: main 555 ms, forced partitioned 598, forced collected 625. Peak RSS is
about 200 MiB more with the swap in every round (405-419 against 609-682), which is the doubled
build table. The forced swap never beat main's best, and was a tenth to a fifth slower where the
host was quietest. Not run: Q5 and Q8 as controls, as no code changed.

The forced swap was a scratch edit of `BuildOnSmaller` (an environment variable that swapped the
join whose key is `o_orderkey`), built in a separate target dir and not committed.

## Method and caveats

- Baseline binary built from 4a7a7ea in its own target dir; the forced one from the same tree with
  the scratch edit. Commands: `DIR=... QUERIES=7 RUNS=5 ENGINE=burrmill [Q7_FORCE=partitioned|collect]
  burrmill-bench tpch`.
- DuckDB's plan came from `duckdb-2.0.1/duckdb -no-agent` over views on the same Parquet files.
  Its time was not measured here; the figure above is its row counts.
- The order of joins above this one (`customer`, then both `nation`s) is the same in the three
  Burrmill plans. Answers were not compared (`ANSWERS` unset); this is a plan note, not a change.
- Where a plan with the nation filter propagated would differ is a query whose two sides are
  further apart than `MARGIN` once it is seen; Q7 is not one.
