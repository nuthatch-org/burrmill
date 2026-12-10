# Late materialisation of the non-filter columns: tried, slower at SF10, not merged

Docs only. **No code change and no speedup is claimed.** The question was whether a scan that
`StaticRowFilters` leaves to the filter above the reader (`df/staticfilters.rs`) should instead
evaluate its predicate in the reader in one pass, so the columns the predicate does not read decode
only for the rows it keeps. It is slower on every query it changed at SF10.

## What exists already

The reader already does this, per conjunct: with `pushdown_filters` each conjunct is an Arrow
`ArrowPredicate` over the rows the ones before it kept, and the other columns decode for the rows
all of them keep. `StaticRowFilters` turns that off for most scans because on unclustered columns it
costs more than it saves (#433: Q6's `lineitem` scan 3.27 s of CPU in the reader against 1.84 s read
whole). So the open shape is a scan with the row filter off.

## What was tried

Branch `late-mat-experiment-3c0` (head `50e9e05`, no PR): `ParquetSource::with_single_pass_filter`,
which makes `build_row_filter` merge every pushable conjunct that reads no dictionary column into one
`ArrowPredicate` over the union of their columns (one pass, the filter columns decoded once), and a
rule in `StaticRowFilters`: where it would have turned the row filter off, use the single pass
instead if the scan reads a column the predicate does not, and the footers' column statistics, run
through `analyze` over the predicate's static conjuncts, say it keeps 50% of the rows or fewer.
`pushdown_rows_pruned` showed the path ran (SF10, `ANALYZE=1`): Q6 58.85 M of 59.99 M rows, Q12
14.71 M, Q14 59.24 M, Q15 57.72 M, Q20 59.98 M. Q1 (98% kept by statistics) stayed on the old path
(0). `df_staticfilters` passed with a Q6-shaped test asserting the answer and the rows dropped in the
reader.

## Measurements (measured)

Host load is the 1-minute `uptime` figure at the start of each run; the host was shared throughout,
so all of these are **noisy** (load1 8.8 to 11.5, over the 2 the rules ask for). Baseline is an
origin/main (`c19a8f5`) build in its own target dir, the other the branch, both `--release`, run
alternately.

```
DIR=~/burrmill-orchestra/data/tpch/sf10 DUCKDB=~/burrmill-orchestra/bin/duckdb-2.0.1/duckdb \
  QUERIES=1,6,12,14 RUNS=5 THREADS=8 /tmp/bench-{base,new}-3c0 tpch      # base, new, base, new
```

| Q | DuckDB | main, round 1 (load 8.79) | branch, round 1 (9.69) | main, round 2 (9.40) | branch, round 2 (10.08) |
|---|---:|---:|---:|---:|---:|
| 1 | 355-630 | 939 | 551 | 576 | 587 |
| 6 | 140-245 | 347 | 371 | 223 | 380 |
| 12 | 179-280 | 380 | 244 | 243 | 252 |
| 14 | 254-381 | 293 | 315 | 295 | 313 |

(ms, best of 5; every answer `same` as DuckDB's. DuckDB's own times moved 1.7x between runs, which
is the noise.) Q1 is a control: the branch does not change its plan, and it moved from 551 to 587.
Q6 223 to 380 and Q14 293 to 315 are worse; Q12 is level once round 1's slow main run is set aside.

All 22 queries, Burrmill alone, best of 3 per round and the better of two rounds, loads 10.4 to 11.5:

```
DIR=~/burrmill-orchestra/data/tpch/sf10 RUNS=3 THREADS=8 ENGINE=burrmill /tmp/bench-{base,new}-3c0 tpch
```

| Q | main | branch | | Q | main | branch |
|---|---:|---:|---|---|---:|---:|
| 1 | 547 | 574 | | 12 | 242 | 247 |
| 2 | 105 | 111 | | 13 | 453 | 462 |
| 3 | 407 | 558 | | 14 | 284 | 336 |
| 4 | 218 | 229 | | 15 | 269 | 359 |
| 5 | 414 | 477 | | 16 | 97 | 102 |
| 6 | 204 | 383 | | 17 | 411 | 421 |
| 7 | 556 | 563 | | 18 | 255 | 274 |
| 8 | 523 | 530 | | 19 | 408 | 426 |
| 9 | 946 | 983 | | 20 | 356 | 403 |
| 10 | 549 | 728 | | 21 | 1,111 | 1,222 |
| 11 | 67 | 68 | | 22 | 149 | 147 |

No query is faster beyond noise; Q6, Q3, Q10, Q15, Q14, Q20 and Q5 are slower by 13% to 88%. Q15
(a quarter's `l_shipdate`, 4% kept, three other columns read) is the shape most likely to win and
went from 269 to 359. A rule on the count of unread columns would not have found a win either.

## Why it loses (inferred, not profiled)

The pass still decodes every filter column for every row, as reading whole does, and then the reader
decodes the other columns again under a `RowSelection` of scattered rows, which splits their pages
into short runs. At SF10 the pages barely compress, so the decode the selection spares is small and
the skip and re-seek work is not. Where a filter column is also an output column (Q6's
`l_discount`) it is read twice, through the predicate cache (`predicate_cache_records` 29.5 M on
Q15). This is the same cost #433 measured per conjunct; merging the conjuncts removed the repeated
selections between them and not the one at the end.

## Where it could still pay (guessed)

A table of wide text or decimal columns beside one narrow, clustered filter column, where the
selection is a few long runs. Nothing in the TPC-H set is shaped that way, so there is no number to
back a rule, and shipping the path without one would be dead code.
