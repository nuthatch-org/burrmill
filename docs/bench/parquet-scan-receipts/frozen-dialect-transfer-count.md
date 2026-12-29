# frozen-dialect-transfer-count

Kind: full scan. Commit `d236e5431382cf80c3218fcacd60ecbe7ae51b33`. Darwin arm64, 8 threads, median of 5. DuckDB v2.0.1 (Cyanoptera) 8d78114e90.

Losses are published too. A larger binary, a higher peak RSS or a slower median is written here.

| | binary bytes | peak RSS MiB | median latency ms |
|---|---:|---:|---:|
| burrmill | 136780704 | 39 | 8.748 |
| duckdb | 66039328 | 29 | 22.362 |

Statement: `SELECT COUNT(*) AS n FROM transfer`

Files:

- `crates/burrmill/tests/frozen/dialect/segments/transfer-0000000000000000000000000000000000000000000000000000000000000001.parquet` (2591 bytes, sha256 `79e4b1e186a97d3df6460777a9e0b49f3fdc584b54a4cc32e4b1ad21c7da30e6`)

Samples, milliseconds, in run order:

- burrmill: 8.855, 8.746, 8.748, 8.783, 8.207
- duckdb: 22.749, 22.293, 22.392, 22.215, 22.362
