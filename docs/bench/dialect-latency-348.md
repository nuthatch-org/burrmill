# Warm latency for small results (#348)

## Method

Run `STREAM_COLLECT=1 yatr run --agent dialect-latency` for the control and
`yatr run --agent dialect-latency` for direct collection. Save
`.yatr/logs/dialect-latency.log` after each run. Both use the same release
binary and the dialect fixture. The control collects through `sql_for_each`
as `Engine::sql` did before this change. It isolates the collection path within
the new build. It is not a binary built from the parent revision.

Each statement has five warmups and 31 timed pairs, alternating which engine
runs first. Identical SQL lets Burrmill reuse eligible logical plans. DuckDB
prepares each time. Both materialize Arrow output. Each percentile uses nearest
rank within a statement, then each statement gets one vote in the corpus
median. The timed set requires equal counts below 1,000 and successful queries
on both engines. Outside the timer the harness compares ordered, encoded rows
between the two Burrmill paths and separately reports differences with DuckDB.

Direct collection fills the caller's vector on the statement worker. This
removes two channels and per-batch memory sizing and delivery. Streaming
callbacks still run on the caller with bounded read-ahead.

## lodestar_disputes

The [2026-09-25 profile](../progress-log.md#the-fixed-cost-of-a-query--2026-09-25)
measured the last of six runs on the ThinkPad nest. For eight rows and 18
operators, planning took 4.33 ms (0.49 identifier names, 0.22 parsing and
rewrites, 0.18 SQL to plan, 2.54 analysis and optimization, 0.90 physical
planning). Execution took 3.14 ms. These sum to 7.47 ms. Identifier caching
has since changed and the fixture lacks that nest. This historical split
cannot establish the current view's latency or its savings from collection.

## Measurements on 2026-12-28

Release binary at ff2c0ea8, eight threads, reused text. The table shows
medians in microseconds on the same 314 statements with identical encoded
results. Ratios are medians of individual Burrmill/DuckDB pairs, rounded to
three decimals. The two consecutive runs used the prebuilt binary via yatr
while local CI ran. [Per-statement timings](dialect-latency-348.tsv) include
the two differing results, marked in the last column.

| Collection | Burrmill p50 | DuckDB p50 | Ratio | Burrmill p95 | DuckDB p95 | Ratio |
|---|---:|---:|---:|---:|---:|---:|
| Streaming control | 1617 | 4205 | 0.385 | 2129 | 7804 | 0.357 |
| Direct | 1125 | 2529 | 0.434 | 1637 | 3505 | 0.482 |

Both runs skipped 54 of 370 statements. On all 316 timed statements the two
Burrmill paths agreed. Both differed from DuckDB on the same two queries
(large numeric casts to DOUBLE and integer division). Including them leaves
the direct medians unchanged. Direct p50 was at or below DuckDB on 289/316.
DuckDB's own timings shifted substantially. The corpus runs show relative
latency within each run and cannot isolate a collection speedup across runs.

To measure the fixed cost, run the same task with `SQL='SELECT 1' WARMUP=25
REPEATS=501`, alternating `STREAM_COLLECT` in order 1,0,0,1,1,0,0,1. The
four control p50s were 150, 174, 127, 126 µs and the direct p50s were 116,
124, 122, 135 µs. Their conventional medians were 138.5 and 123 µs, a
15.5 µs reduction. The corresponding DuckDB medians were 210.5 and 197.5 µs.
Host variation therefore limits how much of the reduction can be attributed
to collection alone. All eight checks matched.
