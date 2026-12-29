# corpus-transfer-empty

Kind: predicate a zone map can skip. Commit `d236e5431382cf80c3218fcacd60ecbe7ae51b33`. Darwin arm64, 8 threads, median of 5. DuckDB v2.0.1 (Cyanoptera) 8d78114e90.

Losses are published too. A larger binary, a higher peak RSS or a slower median is written here.

| | binary bytes | peak RSS MiB | median latency ms |
|---|---:|---:|---:|
| burrmill | 136780704 | 42 | 9.042 |
| duckdb | 66039328 | 30 | 22.265 |

Statement: `SELECT COUNT(*) AS n FROM transfer WHERE block_number >= 1000`

Files:

- `corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000000.parquet` (5727 bytes, sha256 `6982157edc11dd38d891103381f6ee792fc0c8155b109b9ed8606b6d4f13dda0`)

Samples, milliseconds, in run order:

- burrmill: 9.062, 8.403, 8.875, 9.042, 9.196
- duckdb: 23.117, 22.265, 22.194, 22.112, 22.533
