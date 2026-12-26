# ClickBench Q36: keys that are shifts of another key

Measured on 2026-12-26 for #433 on an 18-core Apple Silicon Mac with 48 GiB, over the
99,997,497-row `hits.parquet`, DuckDB CLI 2.0.1, eight threads and a 2 GiB engine limit.
Warm: one discarded run, then five; times are whole-process medians.

## Ranking

The 23 ordered matches [#634](clickbench.md) found slower, rerun here at `d725a7a` and
ordered by milliseconds lost to DuckDB. #634's own loss is from its Linux host.

| Query | Burrmill ms | DuckDB ms | Lost here | Lost in #634 |
|---|---:|---:|---:|---:|
| Q30 | 1911 | 88 | 1823 | 4219 |
| Q24 | 1838 | 895 | 943 | 2594 |
| Q23 | 1665 | 975 | 690 | 2764 |
| Q36 | 677 | 298 | 379 | 591 |
| Q31 | 668 | 430 | 237 | 390 |
| Q10 | 681 | 446 | 235 | 741 |
| Q16 | 502 | 305 | 197 | 640 |
| Q9 | 509 | 320 | 189 | 639 |
| Q13 | 620 | 431 | 189 | 440 |
| Q5 | 443 | 271 | 172 | 231 |
| Q15 | 607 | 462 | 144 | 1259 |
| Q7 | 196 | 90 | 107 | 130 |
| Q37 | 168 | 105 | 63 | 116 |
| Q27 | 355 | 301 | 54 | 560 |
| Q3 | 136 | 94 | 42 | 117 |
| Q6 | 475 | 439 | 36 | 147 |
| Q26 | 273 | 241 | 32 | 259 |
| Q12 | 157 | 149 | 8 | 31 |
| Q11 | 143 | 137 | 6 | 35 |
| Q38 | 86 | 101 | -15 | 17 |
| Q4 | 127 | 144 | -17 | 98 |
| Q21 | 725 | 761 | -35 | 113 |
| Q14 | refused | | | 621 |

Q14 runs out of the 1,792 MB budget on this host. Q31's rows differ from DuckDB's only in
which of the groups tied at count 1,058 is tenth.

Q30, Q24 and Q23 were passed over: each already has a change on an unmerged branch
(`agent/q-20261222-072004-de6` for Q30, `agent/q-20261223-232012-cb6` for the other two).
Q36 is the largest loss left.

## Profile

`EXPLAIN ANALYZE` showed both aggregates keyed by `ClientIP` and three
`checked_sub(ClientIP, n)`. The partial one reported 3.31 s of `elapsed_compute` summed over
partitions and the final one 0.89 s, hashing, repartitioning and holding four keys for
9.76M groups that `ClientIP` alone identifies.

## Change

`ShiftedGroupKeys` drops a key that is an integer key column plus or minus a literal, and
computes it from the groups. It applies only under a sort with a fetch, which reads every
group, so a shift that overflows still refuses.

## Five warm pairs

Q16 and Q13 share the grouped hash aggregate and are left alone by the rule. Runs alternate
which binary goes first. Peak RSS and CPU are from `wait4`; one-minute load was 5 to 6.

| Query | Before ms | After ms | Before CPU s | After CPU s | Before MiB median / max | After MiB median / max |
|---|---:|---:|---:|---:|---:|---:|
| Q36 | 626 | 426 | 4.23 | 2.92 | 1403 / 1458 | 1058 / 1139 |
| Q16 | 448 | 451 | 3.15 | 3.14 | 2226 / 2312 | 2215 / 2298 |
| Q13 | 580 | 585 | 3.92 | 3.94 | 1704 / 1745 | 1713 / 1779 |

Q36's five pairs, before/after ms: 630/425, 607/416, 616/426, 626/440, 631/432.

For each query all ten CSV outputs, before and after, were byte-identical, and matched
DuckDB's row for row. DuckDB took 298 ms on Q36 in the ranking run.
