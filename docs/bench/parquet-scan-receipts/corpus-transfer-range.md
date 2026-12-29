# corpus-transfer-range

Kind: range predicate. Commit `d236e5431382cf80c3218fcacd60ecbe7ae51b33`. Darwin arm64, 8 threads, median of 5. DuckDB v2.0.1 (Cyanoptera) 8d78114e90.

Losses are published too. A larger binary, a higher peak RSS or a slower median is written here.

| | binary bytes | peak RSS MiB | median latency ms |
|---|---:|---:|---:|
| burrmill | 136780704 | 43 | 9.634 |
| duckdb | 66039328 | 30 | 22.868 |

Statement: `SELECT COUNT(*) AS n FROM transfer WHERE block_number >= 100 AND block_number < 200`

Files:

- `corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000000.parquet` (5727 bytes, sha256 `6982157edc11dd38d891103381f6ee792fc0c8155b109b9ed8606b6d4f13dda0`)
- `corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000001.parquet` (5851 bytes, sha256 `e96a0a625ba9d5ff218dbb87f7ce9bcc039452b518f34c092f863abd995d4911`)
- `corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000002.parquet` (5861 bytes, sha256 `c5fc1a28700032e6a1ba4b183358dd52b4afd591584e2e2806a8a8ea29d10aee`)

Samples, milliseconds, in run order:

- burrmill: 9.634, 9.475, 9.375, 9.674, 9.924
- duckdb: 22.523, 22.868, 22.665, 23.417, 22.966
