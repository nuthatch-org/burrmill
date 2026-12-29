# frozen-dialect-label-count

Kind: full scan. Commit `d236e5431382cf80c3218fcacd60ecbe7ae51b33`. Darwin arm64, 8 threads, median of 5. DuckDB v2.0.1 (Cyanoptera) 8d78114e90.

Losses are published too. A larger binary, a higher peak RSS or a slower median is written here.

| | binary bytes | peak RSS MiB | median latency ms |
|---|---:|---:|---:|
| burrmill | 136780704 | 39 | 8.112 |
| duckdb | 66039328 | 29 | 22.048 |

Statement: `SELECT COUNT(*) AS n FROM label`

Files:

- `crates/burrmill/tests/frozen/dialect/segments/label-0000000000000000000000000000000000000000000000000000000000000002.parquet` (722 bytes, sha256 `ca12d824cc2e741eb49713f8998ef5455543c5daa512b5d27bb4900e6d7bdaa5`)

Samples, milliseconds, in run order:

- burrmill: 8.476, 7.918, 8.161, 7.763, 8.112
- duckdb: 22.075, 22.048, 22.278, 22.012, 22.024
