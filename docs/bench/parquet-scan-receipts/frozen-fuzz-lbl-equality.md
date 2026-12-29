# frozen-fuzz-lbl-equality

Kind: equality predicate. Commit `d236e5431382cf80c3218fcacd60ecbe7ae51b33`. Darwin arm64, 8 threads, median of 5. DuckDB v2.0.1 (Cyanoptera) 8d78114e90.

Losses are published too. A larger binary, a higher peak RSS or a slower median is written here.

| | binary bytes | peak RSS MiB | median latency ms |
|---|---:|---:|---:|
| burrmill | 136780704 | 43 | 8.632 |
| duckdb | 66039328 | 30 | 22.877 |

Statement: `SELECT COUNT(*) AS n FROM lbl WHERE weight = 0`

Files:

- `crates/burrmill/tests/frozen/fuzz/lbl-0000000000000000000000000000000000000000000000000000000000000001.parquet` (1103 bytes, sha256 `1f7ad87eb5e9f22ef8e3cdbd2644aaa3ece9409d5948411843276a9c439d623f`)

Samples, milliseconds, in run order:

- burrmill: 8.928, 8.632, 8.378, 8.662, 8.472
- duckdb: 22.534, 22.868, 22.877, 23.198, 22.969
