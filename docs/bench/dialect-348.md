# Small answers on the dialect corpus (#348)

Measured on a shared Linux host with the release build of `burrmill-bench`.
[Paired p50s in microseconds](dialect-348.tsv) include the SQL and row count for every
statement both engines answered with equal counts below 1,000. The first run
(`pair`) measured d725a7a then d5f665a, the second (`reverse`) d5f665a then d725a7a,
within each mode. Each build has its own DuckDB control. Both engines used eight
threads, alternating first within a statement, five warmups then 31 timed rounds
returning Arrow batches. The commands for each binary were

```sh
burrmill-bench dialect-parity
taskset -c 16-23 burrmill-bench dialect-latency
FRESH=1 taskset -c 16-23 burrmill-bench dialect-latency
```

Measured across the 314 statements with matching encoded results, each cell gives
the geometric mean of Burrmill p50 divided by DuckDB p50 and the count at or below
DuckDB. Warm repeats identical text. Fresh changes a trailing comment each round
to force planning while keeping the engines and data warm.

| Run | Mode | Before | After |
|---|---|---:|---:|
| First | Warm | 0.498 (284) | 0.466 (289) |
| Reverse | Warm | 0.503 (284) | 0.477 (287) |
| First | Fresh | 1.532 (47) | 1.388 (79) |
| Reverse | Fresh | 1.411 (72) | 1.421 (70) |

Measured parity reports were byte-identical across builds for 370 cases. Both
reported 314 matches, 32 joint refusals, 17 known differences and seven unexpected
differences (exit 1). Of the 316 timed statements, two differed on values
(HUGEINT to DOUBLE and decimal integer division). The TSV marks both DIFF.
The remaining 54 cases did not qualify for timing.

Inferred from the two runs, skipping five sorting walks improved relative warm
latency. Fresh results were inconsistent. Absolute timings varied substantially
even for DuckDB, so these runs cannot establish an absolute speedup or identify
the largest planning cost. The per-statement target remains unmet.

## lodestar_disputes

The [archived engine run](profile-views-thinkpad-2026-10-22.txt) measured eight
matching rows at 8 ms versus DuckDB's 4 ms. A separate [DataFusion probe](df-views-thinkpad-1925seg.txt)
recorded 0 ms logical and 2 ms physical planning (whole milliseconds, last
repeat), and 4 ms median total. Execution time cannot be recovered by subtracting
those figures. The source nest is absent from this checkout, so a current
Burrmill planning and execution split remains open.
