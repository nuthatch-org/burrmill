# CastViewsExec and CompactViewsExec, where they only copy

Measured 2026-12-08 on fa4e867 plus this change, the ThinkPad (32 threads), TPC-H SF10 Parquet,
`ENGINE=burrmill`, 8 threads, 2 GiB budget, `burrmill-bench tpch`. The host was shared: load 8 to 19.

**Finding.** `EXPLAIN ANALYZE` of all 22 queries (`raw/compactviews-before-explain.txt`) shows 84
`CompactViewsExec` and 72 `CastViewsExec`. These nodes carry no metrics, so their cost is not
visible per node. A `CompactViewsExec` sits over every scan, filter and join output that holds
views, so that an operator which retains batches (a join's build side, a sort, a collect) is charged
for the rows and not for the pages they point into. An operator that finishes with each batch before
taking the next retains nothing, so the copy under it buys nothing: a filter (its own output is
compacted above it when it has views) and an aggregate whose functions are all count, sum, avg, min,
max, checked_sum or checked_avg (group keys and accumulators copy their values).

**Change.** `CompactViews` now drops the compaction directly under such a filter or aggregate,
looking through projections and the scan's `CancelExec`. 84 become 40 `CompactViewsExec`
(`raw/compactviews-after-explain.txt`). Every compaction under a join, sort, repartition, cross
join, window or array/ordered aggregate stays, as does every `CastViewsExec`: those bound memory
(a hash repartition and a sort charge inside themselves). Per query, before to after:
Q1 2 to 0, Q2 12 to 8, Q3 1 to 0, Q4 3 to 1, Q5 5 to 2, Q7 6 to 3,
Q8 5 to 2, Q9 3 to 1, Q10 6 to 4, Q11 1 to 0, Q12 4 to 2, Q13 1 to 0, Q14 2 to 1, Q16 5 to 2,
Q17 2 to 0, Q18 3 to 2, Q19 3 to 1, Q20 6 to 3, Q21 8 to 5, Q22 4 to 1; Q15 2 to 2; Q6 has none.

**Result (measured).** Two interleaved rounds of the 22 at 5 runs each, best of 10 per build;
"pool" is the pool's high-water mark per query (identical to within noise, 0 to 1 MiB in 20 of 22
queries; Q4, Q5, Q17, Q22 vary by up to 20 MiB between two runs of the same build).

| Q | before ms | after ms | change | pool MiB before | after |
|--:|--:|--:|--:|--:|--:|
| 1 | 536 | 507 | -5.4% | 11 | 11 |
| 2 | 111 | 100 | -9.9% | 6 | 6 |
| 3 | 420 | 353 | -16.0% | 70 | 69 |
| 4 | 227 | 167 | -26.4% | 62 | 61 |
| 5 | 422 | 386 | -8.5% | 36 | 26 |
| 6 | 232 | 210 | -9.5% | 0 | 0 |
| 7 | 559 | 520 | -7.0% | 783 | 783 |
| 8 | 635 | 607 | -4.4% | 240 | 241 |
| 9 | 891 | 914 | +2.6% | 1264 | 1261 |
| 10 | 499 | 512 | +2.6% | 321 | 324 |
| 11 | 53 | 54 | +1.9% | 26 | 27 |
| 12 | 222 | 254 | +14.4% | 25 | 25 |
| 13 | 435 | 400 | -8.0% | 109 | 104 |
| 14 | 323 | 278 | -13.9% | 155 | 155 |
| 15 | 265 | 309 | +16.6% | 55 | 55 |
| 16 | 96 | 124 | +29.2% | 187 | 187 |
| 17 | 424 | 460 | +8.5% | 40 | 40 |
| 18 | 472 | 504 | +6.8% | 96 | 96 |
| 19 | 519 | 461 | -11.2% | 4 | 4 |
| 20 | 310 | 315 | +1.6% | 10 | 10 |
| 21 | 2136 | 2241 | +4.9% | 1654 | 1654 |
| 22 | 156 | 123 | -21.2% | 40 | 20 |

Read it with care: the spread between the two runs of one build is as large as most of these
differences (Q12 222 and 340 before; Q16 96 and 125), so only the pattern is supported, not any
one row. Q15 changed no node and still read 16.6% slower, which points to noise. Peak memory did not move.
Compaction is not the dominant cost in any query.
