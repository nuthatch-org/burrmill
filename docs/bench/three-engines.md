# Burrmill, DuckDB and datafusion-cli, side by side (#394)

The evidence behind the comparison table in the README and on the demo's `compare.html`, one
section per row. Measured 2026-12-23: **burrmill** built from 691f41b (`--release`, `burrmill 0.5.11,
datafusion 55.3.0`; the tree was ahead of the v0.5.11 release), **DuckDB 2.0.1**'s release CLI
(`v2.0.1 (Cyanoptera) 8d78114e90`) and **datafusion-cli 55.2.0**, one patch behind the DataFusion
Burrmill pins. Each CLI ran with its defaults unless the row says otherwise. The statements and
what each engine printed are in [three-engines.txt](three-engines.txt), made by
[three-engines.sh](three-engines.sh). These are probes of particular statements, not surveys: a
row says what happened to that statement.

## Integer overflow in a product

`SELECT 10000000000 * 10000000000`. Burrmill and DuckDB refuse it. datafusion-cli answers
`7766279631452241920`.

## Integer overflow in a sum

`SUM` of the `BIGINT`s `9223372036854775807` and `1`. Burrmill and DuckDB answer
`9223372036854775808`. datafusion-cli answers `-9223372036854775808`.

## Decimal division

`CAST(1 AS DECIMAL(18,2)) / CAST(3 AS DECIMAL(18,2))`. `burrmill --strict` refuses it and names
`div(a, b, scale, 'half_even')`; without `--strict` Burrmill follows DuckDB
([sql.md](../sql.md#strict-decimals)). DuckDB answers `0.3333333333333333` and datafusion-cli
`0.333333`. Neither was looked through for a setting like `--strict`.

## One answer at any thread count and layout

`SUM` and `AVG` of 2,000,000 `DOUBLE`s of very different magnitudes, read as one Parquet file and
as sixteen holding the same rows in another order, at 1, 2, 4, 8 and 16 threads, three runs of
each: 30 runs an engine. The number of distinct answers: Burrmill 1, with and without
`--deterministic`; DuckDB 25; datafusion-cli 4 (the two vary from run to run). The differences are in the last digits.
DuckDB and datafusion-cli were run with their defaults and their ordinary `SUM` and `AVG`.

## Receipts

`burrmill q --receipt r.json` then `burrmill verify r.json FILE` verifies; after the file is
replaced, `verify` refuses it. Neither DuckDB's nor datafusion-cli's `--help` names a receipt or
a verification.

## SQL that names a file

`SELECT * FROM '/path/to/outside.csv'`, a file not given to the program. Burrmill refuses: no
table has that name. DuckDB and datafusion-cli read it. DuckDB with
`SET enable_external_access=false` refuses it. Burrmill's threat model and what it does not
defend are in [sandbox.md](../sandbox.md).

## SQL that writes a file

`COPY (SELECT 1 AS x) TO '/path/to/written.csv'`. Burrmill refuses and writes nothing. DuckDB and
datafusion-cli write it (defaults; DuckDB's lock-down setting was tried on the read only).

## Creating a table

`CREATE TABLE made (x INT)`. Burrmill refuses: it answers queries only. DuckDB and datafusion-cli
accept it.

## The widest HUGEINT

`CAST('170141183460469231731687303715884105727' AS HUGEINT)`, which is 2^127 - 1. DuckDB answers.
Burrmill refuses: its `HUGEINT` is `DECIMAL(38,0)`. datafusion-cli has no `HUGEINT` type.

## Size in a browser tab

The `.wasm` file alone, in bytes, and after `gzip -9`, fetched 2026-12-23:

| Build | bytes | gzip -9 |
|---|---:|---:|
| Burrmill, `pkg/burrmill_wasm_bg.wasm` as served by burrmill-demo.vercel.app (SHA-256 `542b56ef…91464f`) | 32,734,782 | 6,930,662 |
| DuckDB-Wasm, `@duckdb/duckdb-wasm` 1.33.1-dev57.0 from npm, `duckdb-eh.wasm` | 35,913,747 | 8,057,777 |
| the same package's `duckdb-mvp.wasm` | 41,325,187 | 9,181,520 |
| the same package's `duckdb-coi.wasm` | 35,644,774 | 8,125,902 |

So DuckDB runs in a browser tab too. The two builds do not hold the same functions, and neither
JavaScript glue nor anything a build downloads later is counted. datafusion-cli is a native
program; no browser build of DataFusion was measured.

## Reading a 1 GB CSV

`SELECT COUNT(*), SUM(qty), MAX(who)` over a CSV of 22,000,000 rows (1,008,246,831 bytes) at 8
threads, wall time of the whole process, after one warm-up, three runs, all from one run of the
script (1-minute load 14 on 32 threads, a shared machine). All three gave the same answer.

| Engine | ms, three runs | best |
|---|---|---:|
| Burrmill | 1,206 / 1,324 / 1,446 | 1,206 |
| DuckDB 2.0.1 | 660 / 616 / 608 | 608 |
| datafusion-cli 55.2.0 | 462 / 492 / 472 | 462 |

This is one statement, which lets an engine skip the columns it does not name.
[csv-ingest.md](csv-ingest.md) reads every column into a table, Burrmill against DuckDB.
