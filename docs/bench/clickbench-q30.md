# ClickBench Q30: sums of one shifted column

For #385, from the full-file run in #634. Measured on 2026-12-22.

## Why Q30

Of the 28 queries whose answers matched DuckDB in order in #634, Q30 lost the most time:
4375.83 ms against 156.42 ms, 4219 ms more (the next, Q23, was 2764 ms). It is 90 sums,
`SUM(ResolutionWidth)` to `SUM(ResolutionWidth + 89)`, with no filter and no keys.

On the fixture, `EXPLAIN ANALYZE` put 6.68 s of compute in the `AggregateExec` and under 10 ms in
each other operator. That one operator made the 89 additions and folded 90 sums.

## The change

`df/shiftedsums.rs` reads three or more such sums of one column as one `sum`, one `count` and
`sum + c * count`. Burrmill types `c` as the column where it fits, so `ResolutionWidth + 30000`
refuses at the first row past 32767. The rewrite keeps that: a row refuses exactly when the
column's `max` (or, for a negative `c`, its `min`) does, and that one addition is still made. The
refusal now names the extreme value, not the first row that overflowed. BIGINT and unsigned
columns, grouped aggregates, `DISTINCT` and `FILTER` are left as they were.

After the change the fixture's `AggregateExec` took 0.18 s.

## The fixture

[`clickbench-q30.py`](clickbench-q30/clickbench-q30.py) builds it from
[the count of each `ResolutionWidth`](clickbench-q30/clickbench-q30-widths.csv) in the published
file: 99,997,497 rows, 2,159 values from 0 to 11492, no NULLs. The fixture has 10,000,464 rows,
the same values in proportion (each kept at least once), mean 1513.50 against 1513.49, one
SMALLINT column, Snappy. All rows are selected, as in Q30. Two builds gave the same bytes
(SHA-256 `b34194cd...`, 1.45 MB, DuckDB 2.0.1).

It does not keep the file's row order: a fixed permutation scatters the runs of equal values, and
there are no other columns, date conversions or 226-row-group layout.

```
python3 -I docs/bench/clickbench-q30/clickbench-q30.py fixture /tmp/q30.parquet
python3 -I docs/bench/clickbench-q30/clickbench-q30.py run /tmp/q30.parquet BEFORE AFTER
python3 -I docs/bench/clickbench-q30/clickbench-q30.py run hits.parquet BEFORE AFTER --full
```

## Results

15 pairs each, alternating order, one discarded warm-up, fresh processes, warm file cache.
Before is `3ccdb82`, after is that plus this change, both `cargo build --release`. Eight threads,
2 GiB engine limit. Peak memory is the process's maximum resident set.

| Data | Engine | Median ms (range) | Median peak RSS | Answers equal to DuckDB's |
|---|---|---:|---:|---:|
| fixture | before | 6459 (6138-7997) | 70.0 MiB | 15/15 |
| fixture | after | 280 (226-758) | 71.2 MiB | 15/15 |
| fixture | DuckDB 2.0.1 | 703 (332-1413) | 56.1 MiB | |
| full file | before | 13201 (11847-15233) | 104.9 MiB | 15/15 |
| full file | after | 1287 (522-2627) | 105.5 MiB | 15/15 |
| full file | DuckDB 2.0.1 | 2013 (816-3663) | 93.7 MiB | |

| Data | Median paired after - before | Median paired after / before | Pairs faster after |
|---|---:|---:|---:|
| fixture | -6131 ms | 0.042 | 15/15 |
| full file | -12338 ms | 0.099 | 15/15 |

Each answer is all 90 values, compared as CSV text. Peak memory did not fall.

The host was a shared 12-vCPU AMD EPYC VM with 47 GiB, one-minute load 4.4 to 9.1. The spread
within each row is wide, and these times do not compare with #634's, which came from another
machine. The full-file runs are Q30 only; the other 42 queries were not timed again.
Trials: [fixture](clickbench-q30/fixture.jsonl), [full file](clickbench-q30/full.jsonl).
