# CompactViewsExec under CastViewsExec

Measured 2026-12-12 on 03bc310 plus this change, the ThinkPad (32 threads, load 4 to 12 from other
jobs), TPC-H SF10 Parquet, `ENGINE=burrmill`, 8 threads, 2 GiB budget, `burrmill-bench tpch`.

**Finding.** A hash repartition or a sort over view columns runs over a `CastViewsExec` that casts
the views to offsets (`over_offsets`). The pass also wrapped that operator's child in a
`CompactViewsExec`, which copies the rows out of their buffers, and the cast then copied them again.
The cast produces exactly the rows' bytes, so the compaction under it bought nothing.

**Change.** `over_offsets` drops the `CompactViewsExec` under the cast, looking through projections
and the scan's `CancelExec` as the filter/aggregate case already does. `ANALYZE=plan` of the 22
queries (`raw/compactviews-under-cast-{before,after}-explain.txt`): `CompactViewsExec` 38 to 24,
`CastViewsExec` 70 to 70 (unchanged: those bound memory, a hash repartition and a sort charge
inside themselves). Per query, before to after: Q2 8 to 6, Q8 2 to 1, Q9 1 to 0, Q10 4 to 1,
Q14 1 to 0, Q15 2 to 1, Q16 1 to 0, Q18 2 to 1, Q19 1 to 0, Q21 5 to 4, Q22 1 to 0; the rest unchanged.

**Timing (measured, no effect found).** Two interleaved rounds of the 11 queries whose plan changed,
`RUNS=5`, best of the two rounds, Burrmill ms before to after: Q2 103/106, Q8 513/502, Q9 967/972,
Q10 558/568, Q14 287/274, Q15 282/258, Q16 99/100, Q18 261/279, Q19 411/419, Q21 1126/1164,
Q22 150/149. Differences are within the spread between two runs of one build (Q9 967 to 1429,
Q21 1126 to 1793 on the same binary), peak RSS is the same to within 1 MiB. The cut removes
a pass over rows but not a measurable cost at SF10; `CastViewsExec` was not reduced.
