# frozen-dialect-wide-count

Kind: full scan. Commit `d236e5431382cf80c3218fcacd60ecbe7ae51b33`. Darwin arm64, 8 threads, median of 5. DuckDB v2.0.1 (Cyanoptera) 8d78114e90.

Losses are published too. A larger binary, a higher peak RSS or a slower median is written here.

| | binary bytes | peak RSS MiB | median latency ms |
|---|---:|---:|---:|
| burrmill | 136780704 | 39 | 8.028 |
| duckdb | 66039328 | 29 | 22.331 |

Statement: `SELECT COUNT(*) AS n FROM wide`

Files:

- `crates/burrmill/tests/frozen/dialect/segments/wide-0000000000000000000000000000000000000000000000000000000000000003.parquet` (682 bytes, sha256 `36af6df963c82244885b4ade51ebb2ee4d836a262f7c7035760b8e90dacba28d`)

Samples, milliseconds, in run order:

- burrmill: 8.335, 8.355, 8.028, 7.897, 7.725
- duckdb: 22.331, 22.348, 22.399, 22.120, 22.156
