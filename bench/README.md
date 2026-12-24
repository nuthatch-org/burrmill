# The performance gate and the benchmark receipts (#661)

| Path | What it is |
|---|---|
| `data/` | The fixed inputs: 160,000 events in four files and 5,000 accounts, generated, committed |
| `queries/*.sql` | The gated queries: `q*` ordinary shapes, `s*` stress cases |
| `queries/corpus/*.sql` | Queries over a real corpus, in receipts only |
| `reference.json` | The pinned DuckDB's answer checksum for each gated query |
| `baseline.json` | Instructions and allocations each gated query is held to |
| `receipts/*.json` | Burrmill beside DuckDB 2.0.1, one file per query |

The tool is `crates/burrmill-gate`.

## The gate

`yatr run perf-gate` (CI job `perf-gate`; Linux with valgrind) runs every query of `queries/` in a
release build at one thread and fails when

- its instructions (callgrind's count of the process, less that of the same process stopped before
  the query) are more than 3% over `baseline.json`;
- its heap allocations (counted by the gate's allocator around the query) are above
  `baseline.json` at all;
- its answer's checksum is not the one in `reference.json`.

The task then runs the gate again with `BURRMILL_GATE_INJECT=1`, which runs each statement twice,
and fails unless the gate does: every CI run shows the gate catching a regression.

The counts follow the compiler, libc and valgrind, so `baseline.json` is taken from the CI runner
(its `environment` says which) and another machine can fail against it with no change at all. To
compare two commits locally, write your own and gate against it:

```sh
cargo run --release -p burrmill-gate -- check --measured /tmp/before.json   # at the old commit
cargo run --release -p burrmill-gate -- check --baseline /tmp/before.json   # at the new one
```

`VALGRIND` names the valgrind binary if it is not `valgrind` on `PATH`.

### Moving the baseline

A change that is meant to cost more (or that costs less, which the gate does not take in by
itself) updates `baseline.json` in the same PR, and the PR says why. The `perf-gate` job uploads
what it measured, pass or fail:

```sh
gh run download RUN_ID -n perf-measured -D /tmp/perf && cp /tmp/perf/measured.json bench/baseline.json
```

The same goes for a new runner image, compiler or dependency that moves the counts.

A new or changed query, or new data (`cargo run --release -p burrmill-gate -- data`), also needs
`reference.json` again, from the pinned CLI, and then the baseline and receipts:

```sh
cargo run --release -p burrmill-gate -- reference --duckdb path/to/duckdb
```

## Receipts

Get DuckDB 2.0.1's CLI (`duckdb-cli-linux-amd64.tar.gz` from its release page), commit, and run
on an otherwise idle machine:

```sh
yatr run receipts -- --duckdb path/to/duckdb
```

For the real corpus, ClickBench's first partition (1,000,000 rows of real web analytics, not
committed: 117 MiB), checked against `corpus.sha256`:

```sh
mkdir -p /tmp/hits && curl -fsSL -o /tmp/hits/hits.parquet \
  https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet
sha256sum /tmp/hits/hits.parquet | cut -d' ' -f1 | diff - bench/corpus.sha256
yatr run receipts -- --duckdb path/to/duckdb --corpus /tmp/hits
```

A receipt names its commit, machine, both versions, the answer checksum (both engines must give
it, or none is written) and, for each engine:

- `cold` and `warm`: 10 runs each, their median, and a "Without N Outliers" median naming the
  runs dropped (Tukey's fences) and why. Cold is a fresh process, wall time from spawn to exit,
  with the files already in the page cache; warm is a repeat in one process. DuckDB's warm times
  are its `.timer`'s, to 1 ms.
- `peak_rss_kib`: the median peak of the cold processes. A child starts from its parent's peak, so
  the tool keeps its own small; `receipt --rss-only` measures this one figure again.
- `instructions` and `heap`: one thread, under callgrind and DHAT, the same way for both engines;
  instructions are the median of the three `instruction_runs`, under valgrind's `--fair-sched=yes`,
  and DuckDB is given `async_threads = 0` for them.
  DHAT sees `malloc` only, so **DuckDB's heap figures leave out what it takes from the jemalloc
  linked into it**: they are a floor, and are not comparable with Burrmill's.
