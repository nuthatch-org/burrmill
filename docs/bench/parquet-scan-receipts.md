# Parquet scan receipts

Tracks #746 and #748; related work: [#661](../../../../issues/661) and
[#666](../../../../issues/666).

Status: implementation only. No measurements have been collected. Linux commands
below have not been executed on this macOS worker. CI stopped at cargo-deny's
read-only advisory database lock; compilation and the parity test remain unverified.

From the repository root on Linux, with the pinned DuckDB 2.0.1 CLI installed:

```sh
export DUCKDB=/absolute/path/to/duckdb
cargo bloodrust worktree status
yatr run --agent scan-pushdown-test scan-pushdown
```

The task uses the release profile. The runner refuses any DuckDB version other
than v2.0.1 and refuses fewer than five rounds. It alternates engine order each
round, warms each engine before measurement, and compares exact sorted row bags
before measuring each case. Duplicate removal and equal-length multiplicity
changes are covered by the unit test. For an end-to-end negative control:

```sh
if BREAK_PARITY=1 yatr run --agent scan-pushdown; then
  echo 'ERROR: parity injection was accepted' >&2
  exit 1
fi
```

Confirm the failure says `scan answers differ`, rather than treating an unrelated
build or executable failure as evidence of parity rejection.

Generated fixtures are `docs/bench/parquet-scan-fixtures/{full,equality,range,row-group-skipping}.parquet`.
Each contains 65,536 sorted Int64 rows, each value repeated twice, with 4,096-row
groups. Full scan returns every row, equality selects 100, range selects 100 to
200 inclusive, and skipping selects values at least 30,000. The final case allows
statistics-based skipping; this harness does not measure actual row groups read.

Successful runs write `parquet-scan-results.md` and `parquet-scan-results.json`
in this directory, including every sample, median, ratio (including losses),
fixture paths and sizes, versions, binary sizes and peak RSS. Binary size is the
benchmark executable, not the shipped CLI. Burrmill RSS is cumulative process
high-water; DuckDB RSS is the maximum fresh-session peak. DuckDB's CLI timer and
Burrmill's batch materialisation measure different output sinks, so these are
end-to-end warm query receipts, not isolated decoder timings. Old receipts are
not overwritten by a failed run and must not be mistaken for that run's results.
