# frozen-fuzz-ev-count

Kind: full scan. Commit `d236e5431382cf80c3218fcacd60ecbe7ae51b33`. Darwin arm64, 8 threads, median of 5. DuckDB v2.0.1 (Cyanoptera) 8d78114e90.

Losses are published too. A larger binary, a higher peak RSS or a slower median is written here.

| | binary bytes | peak RSS MiB | median latency ms |
|---|---:|---:|---:|
| burrmill | 136780704 | 39 | 8.636 |
| duckdb | 66039328 | 29 | 22.369 |

Statement: `SELECT COUNT(*) AS n FROM ev`

Files:

- `crates/burrmill/tests/frozen/fuzz/ev-0000000000000000000000000000000000000000000000000000000000000001.parquet` (6136 bytes, sha256 `950c7ddd3c4a2366a12964d305d52bcd811606e65a64619bc941eaf372a1a0c2`)

Samples, milliseconds, in run order:

- burrmill: 9.170, 8.795, 8.636, 8.034, 8.188
- duckdb: 22.402, 22.996, 22.253, 22.161, 22.369
