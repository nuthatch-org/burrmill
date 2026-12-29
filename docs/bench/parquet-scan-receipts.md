# Reproducing the Parquet scan receipts against DuckDB

A scan receipt is the three numbers for one Parquet scan, Burrmill beside DuckDB, on the same
files and the same thread count. Binary size, peak RSS, and median latency. A loss is published
too: if Burrmill's binary is larger, its peak RSS higher, or its median slower, the receipt says
so. A receipt that hides a loss is not a receipt.

This page does not do the work in [#666](https://github.com/nuthatch-org/burrmill/issues/666)
(late materialisation and zone-map pruning), [#661](https://github.com/nuthatch-org/burrmill/issues/661)
(instruction-count CI and `bench/receipts/`), or
[#746](https://github.com/nuthatch-org/burrmill/issues/746) (a bench-crate scan suite). Those stay
open. The command here is the one that already produces a scan receipt from the fixtures in the
tree.

The older scan notes are measurements, not the procedure:
[scan-profile-decode-2026-12-09.md](scan-profile-decode-2026-12-09.md) and
[q21-shared-scan-2026-12-13.md](q21-shared-scan-2026-12-13.md).

## DuckDB

Pin **v2.0.1**. `docs/bench/nuthatch.sh` fetches the Linux x86-64 CLI, checks the archive sha256
`b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca`, and leaves the binary at
`target/duckdb-2.0.1/duckdb`. `duckdb --version` must start with `v2.0.1`. Another version is
refused. The bundled library in the bench crate reports v1.5.4 and is not this comparison.

## Fixtures

Every path below is in the tree. The receipt hashes each file it reads.

Receipt corpus, three segments of `transfer` (`block_number`, `who`, `amount`, `price`), 100 rows
each. The statements that scan them are `corpus/receipts/statements.sql`.

- `corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000000.parquet`
- `corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000001.parquet`
- `corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000002.parquet`

Frozen dialect answers:

- `crates/burrmill/tests/frozen/dialect/segments/label-0000000000000000000000000000000000000000000000000000000000000002.parquet`
- `crates/burrmill/tests/frozen/dialect/segments/transfer-0000000000000000000000000000000000000000000000000000000000000001.parquet`
- `crates/burrmill/tests/frozen/dialect/segments/wide-0000000000000000000000000000000000000000000000000000000000000003.parquet`

Frozen fuzz inputs:

- `crates/burrmill/tests/frozen/fuzz/ev-0000000000000000000000000000000000000000000000000000000000000001.parquet`
- `crates/burrmill/tests/frozen/fuzz/lbl-0000000000000000000000000000000000000000000000000000000000000001.parquet`

`crates/burrmill/tests/frozen/dialect.jsonl` and `fuzz.jsonl` are the frozen answers, not Parquet.

## The three numbers

Both engines, 8 threads, 5 runs, answers compared before any time is written.

| Number | What it is |
|---|---|
| Binary size | `stat` of the two binaries, in bytes. Burrmill is `target/release/burrmill` from `cargo build --locked --release -p burrmill-cli`. DuckDB is the v2.0.1 CLI. |
| Peak RSS | The process high-water mark of one run, from `wait4`, in MiB. On Linux `ru_maxrss` is KiB. |
| Median latency | The middle of the 5 samples, each a fresh process timed from spawn to exit. DuckDB's `.timer` rounds a scan of these files to 0 ms, so it is not the figure. Every sample is in the receipt. |

A host under load moves the median. Write the load beside the receipt when you publish one. Do
not drop a run because Burrmill lost it. On these fixtures the loss that shows up is size: the
release `burrmill` binary is larger than the v2.0.1 CLI, and its peak RSS on a count is higher.
The latency on a few hundred rows is process start, not a scan. Say which of the three lost.

## Command

Linux x86-64. The fetch is the one `docs/bench/nuthatch.sh` uses, stopped before the bench
build, and checked against the same sha256:

```sh
mkdir -p target/duckdb-2.0.1
archive=target/duckdb-2.0.1/duckdb-cli-linux-amd64.tar.gz
curl -fsSL -o "$archive" \
  https://github.com/duckdb/duckdb/releases/download/v2.0.1/duckdb-cli-linux-amd64.tar.gz
echo "b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca  $archive" | sha256sum -c
tar -xzf "$archive" -C target/duckdb-2.0.1 duckdb
cargo build --locked --release -p burrmill-cli
python3 docs/bench/parquet-scan-receipts.py --test
DUCKDB=target/duckdb-2.0.1/duckdb BURRMILL=target/release/burrmill \
  python3 docs/bench/parquet-scan-receipts.py
```

`DUCKDB` may point at a v2.0.1 CLI you already have. The script refuses any other version.
`sha256sum -c` is the Linux check. The same line with `shasum -a 256 -c` checks the archive on macOS.

Answers are compared first. One mismatch exits 1 and writes nothing for that scan. On agreement
it writes one JSON receipt and one Markdown table per scan. The files:

- `docs/bench/parquet-scan-receipts/corpus-transfer-count.json` and `docs/bench/parquet-scan-receipts/corpus-transfer-count.md`
- `docs/bench/parquet-scan-receipts/corpus-transfer-range.json` and `docs/bench/parquet-scan-receipts/corpus-transfer-range.md`
- `docs/bench/parquet-scan-receipts/corpus-transfer-equality.json` and `docs/bench/parquet-scan-receipts/corpus-transfer-equality.md`
- `docs/bench/parquet-scan-receipts/corpus-transfer-empty.json` and `docs/bench/parquet-scan-receipts/corpus-transfer-empty.md`
- `docs/bench/parquet-scan-receipts/frozen-dialect-label-count.json` and `docs/bench/parquet-scan-receipts/frozen-dialect-label-count.md`
- `docs/bench/parquet-scan-receipts/frozen-dialect-transfer-count.json` and `docs/bench/parquet-scan-receipts/frozen-dialect-transfer-count.md`
- `docs/bench/parquet-scan-receipts/frozen-dialect-wide-count.json` and `docs/bench/parquet-scan-receipts/frozen-dialect-wide-count.md`
- `docs/bench/parquet-scan-receipts/frozen-fuzz-ev-count.json` and `docs/bench/parquet-scan-receipts/frozen-fuzz-ev-count.md`
- `docs/bench/parquet-scan-receipts/frozen-fuzz-lbl-equality.json` and `docs/bench/parquet-scan-receipts/frozen-fuzz-lbl-equality.md`

`corpus-transfer-empty` is the predicate a zone map can skip: `block_number` in that file runs
from 0 to 99, and the predicate asks for 1000.

Commit the JSON and the Markdown together when the measurement is the one you mean to keep.
Regenerate them on the machine you are reporting. A receipt from another machine is that
machine's.

## What this is not

[#746](https://github.com/nuthatch-org/burrmill/issues/746) asks for the same three numbers from
`burrmill-bench`, including a TPC-H shaped predicate. That subcommand is not in the tree. Until
it is, this script is the scan comparison. [#661](https://github.com/nuthatch-org/burrmill/issues/661)
asks for instruction counts under `bench/receipts/`; this page does not write that directory.
[#666](https://github.com/nuthatch-org/burrmill/issues/666) is the pruning work these receipts
are for measuring, and it is not done here.

TPC-H scan times, which need `tpchgen-cli` output and are not these fixtures, stay in
[tpch.md](tpch.md):

```sh
DIR=sf10 THREADS=8 RUNS=5 QUERIES=6 DUCKDB=target/duckdb-2.0.1/duckdb \
  cargo run --locked --release -p burrmill-bench -- tpch
```
