# Wrong-answer sweep

Seeded SQL over small and mid-sized multi-file Parquet, answered by burrmill and by the DuckDB CLI,
and compared. Report: [`docs/research/wrong-answer-sweep/`](../../docs/research/wrong-answer-sweep/2026-12-25.md).
Python's standard library only.

```sh
cargo build --release -p burrmill --features datafusion --example sweep_runner
python3 scripts/wrong-answer-sweep/sweep.py --duckdb PATH/duckdb \
    --runner target/release/examples/sweep_runner --out /tmp/sweep --seeds 0:600 --minutes 30
```

- A seed fixes its tables and statements. `--scale small|mid|big` forces the size (otherwise one
  seed in six is big, about 7 MB a file); `--families join,window` limits the statement shapes.
- Each new kind of failure prints once; every failure is a line of `OUT/failures.jsonl`.
- `--replay SEED SCALE 'SQL'` runs one statement over that dataset in all 13 configurations.
- `repro.sh BURRMILL DUCKDB [DIR RUNNER]` runs the report's minimal reproducers.

The runner is a library example rather than the CLI because the CLI has no spill directory. Ordered
statements carry a total order, so rows compare in sequence; others compare as multisets. Floats
compare at 12 significant digits, over data whose sums are exact.
