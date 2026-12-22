# ClickBench Q30: one-group integer sums

Measured on 2026-12-22 for #385. Q30 had the largest absolute loss among the 28
ordered matches in the full-file run (PR #634): 4,376 ms against DuckDB's 156 ms.

## Profile

`EXPLAIN ANALYZE` on `3ccdb82`: the partial `AggregateExec` reported 27.87 s of
`elapsed_compute`, of 28.3 s process CPU. The argument expressions are evaluated
inside it. Of 144 non-idle thread samples taken with gdb over six runs:

| Frame | Samples |
|---|---:|
| `Groups::fold_narrow`, the sum | 60 |
| `try_binary_no_nulls`, the checked `ResolutionWidth + k` | 56 |
| `try_unary` | 9 |
| `memset` | 9 |
| other | 10 |

## Experiment

An ungrouped aggregate went through the grouped fold with a zeroed group index
per row. It now sums a 64-bit integer batch into one `i128`. Grouped sums and
decimal inputs are unchanged.

## Five warm pairs

One discarded warm-up per binary, then five pairs in alternating order, each run
a fresh process with `--threads 8 --memory 2147483648` over the 99,997,497-row
`hits.parquet`. Release builds, the same statement as #634. Peak RSS and CPU are
from `wait4`.

| Pair | Before ms | After ms | Before CPU s | After CPU s | Before MiB | After MiB |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4491 | 3342 | 28.60 | 19.13 | 100 | 101 |
| 2 | 4452 | 2919 | 28.64 | 18.54 | 102 | 101 |
| 3 | 4456 | 2932 | 28.61 | 18.50 | 100 | 101 |
| 4 | 4767 | 2936 | 29.79 | 18.42 | 100 | 101 |
| 5 | 4480 | 2901 | 28.98 | 18.67 | 101 | 101 |
| median | 4480 | 2932 | 28.64 | 18.54 | 100 | 101 |

The smallest paired gain, 1,149 ms, is over three times the spread of the five
runs before the change (315 ms). Peak memory did not change. The host was shared,
with a one-minute load of about 42 on 32 logical CPUs.

All ten CSV outputs were byte-identical. Their 90 values equal DuckDB 2.0.1's on
the same file.

## What is left

Q30 is still far behind DuckDB. Inferred from the samples: the next cost is
computing ninety `ResolutionWidth + k` columns, which `SUM(x) + k * COUNT(x)`
would avoid. That rewrite has to keep the refusal when `x + k` overflows, and
was not tried.
