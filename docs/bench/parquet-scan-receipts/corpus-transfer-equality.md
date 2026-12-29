# corpus-transfer-equality

Kind: equality predicate. Commit `d236e5431382cf80c3218fcacd60ecbe7ae51b33`. Darwin arm64, 8 threads, median of 5. DuckDB v2.0.1 (Cyanoptera) 8d78114e90.

Losses are published too. A larger binary, a higher peak RSS or a slower median is written here.

| | binary bytes | peak RSS MiB | median latency ms |
|---|---:|---:|---:|
| burrmill | 136780704 | 44 | 8.795 |
| duckdb | 66039328 | 30 | 22.674 |

Statement: `SELECT COUNT(*) AS n FROM transfer WHERE who = '0x0000000000000000000000000000000000000001'`

Files:

- `corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000000.parquet` (5727 bytes, sha256 `6982157edc11dd38d891103381f6ee792fc0c8155b109b9ed8606b6d4f13dda0`)

Samples, milliseconds, in run order:

- burrmill: 9.417, 8.795, 8.749, 8.627, 8.905
- duckdb: 22.801, 22.674, 22.809, 22.539, 22.582
