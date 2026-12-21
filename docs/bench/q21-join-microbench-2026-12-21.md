# Q21 join microbenchmark: the spill fallback against a test-only partitioned hash join (2026-12-21)

`crates/burrmill/tests/df_joinmicrobench.rs` builds Q21's join shape over synthetic keys and
runs it two ways under one 32 MiB pool: the current spill fallback, which `SpillingJoins`
plans as a sort-merge join, and a partitioned hash join that exists only in that test — both
sides hashed into 16 partitions, a partition the pool cannot hold written to the spill
directory as Arrow IPC, each partition joined alone against an in-memory hash table. Nothing
under `crates/burrmill/src` changed.

The build table holds 2,400,000 rows (`k`, `s` as `Int64`, uncompressed Parquet, ~38 MB, so
its hash join does not fit): uniform spreads every key of 800,000 three times; skewed gives
80% of rows to 32 hot keys, 60,000 rows to a key. The probe table holds 1,300,000 rows over
the same keys, so either side of the join is over the half-pool the rule goes by and the
fallback engages. One row in 997 has a NULL key in each.

## Measured (1 thread, 32 MiB pool, this host)

Both joins answered all three shapes — the plain inner join, Q21's `EXISTS` and its `NOT
EXISTS`, the last two with the `<>` beside the key — and agreed with a brute-force hash-map
reference on every count. The fallback's figures are the three SQL statements summed; each
plans separately and sorts both sides anew, which is where its bytes spill. The partitioned
join answers all three shapes in one pass over both sides.

| keys | spill fallback (sort-merge): peak pool | spilled | elapsed | partitioned hash join: peak | spilled | elapsed |
|---|---:|---:|---:|---:|---:|---:|
| uniform | 26 MiB | 134 MiB | 18.8 s | 31 MiB | 33 MiB | 1.4 s |
| skewed | 26 MiB | 134 MiB | 12.1 s | 31 MiB | 31 MiB | 1.1 s |

- peak: the most the statement pool held (`QueryMetrics.peak_memory_bytes`) against the test
  join's own accounting, same 32 MiB budget.
- spilled: the fallback's `spilled_bytes` summed over every operator of each `EXPLAIN
  ANALYZE`; the test join's Arrow IPC bytes.
- The sort-merge join's filter (`s@1 != s@0`) runs per pair inside the merge, which is most
  of its time on the semi and anti shapes; the hash join tests the filter only where the key
  already matched.
- Skew does not move either join much: the hot keys hash apart, and one partition's 60,000
  build rows fit the pool. A single key group larger than the pool would need recursive
  partitioning, which this test does not build.

## Semantics

Duplicate semantics: the inner join answers one row per build-probe pair of a key, so the
three build rows of a uniform key multiply its probe rows by three; both joins count the
same 3,892,174 pairs uniform and 4,554,648 skewed, as the reference does.

NULL semantics: a NULL key never matches, so the inner join and `EXISTS` skip such rows
while `NOT EXISTS` keeps them; the one NULL key in 997 makes each join keep the asking rows
that carry one — 1,304 of the 1,300,000 — as the reference does. The `<>` beside the key
passes for 1,298,696 of the asking rows uniform, and 259,775 skewed, where the join still
matches but the supplier differs on fewer keys.

## Not measured

More partitions, recursive partitioning of an over-pool key group, a second hash function
after a skewed partition, and the fallback's per-statement re-sort against a partitioned
build reused across Q21's two joins.
