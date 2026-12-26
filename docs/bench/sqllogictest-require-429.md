# `require parquet` and `require json` (#429)

The harness now runs files that require `parquet` or `json`. Measured 2026-12-26 at DuckDB
`v2.0.1`, the same checkout run before and after the change on one machine (macOS arm64, 12 jobs,
30 s timeout, without the script's `ulimit -v`).

## The baseline is not updated: a human needs to decide

`docs/bench/sqllogictest.sh` fails with this change, because wrong answers rise: `json` 0 to 32,
`types` 18 to 19, `ordinality` 0 to 1. The gate has no way to accept wrong answers in newly run
records short of `--update`, which rewrites every directory. The baseline, the passes list and
`sqllogictest.md` are therefore as they were, and CI's `sqllogictest` job will stay red until
someone runs `--update` (on Linux) or fixes the answers.

## Totals

| | before | after |
|---|---:|---:|
| pass | 13215 | 13662 |
| refused | 7582 | 9181 |
| wrong | 74 | 108 |
| error | 2639 | 2841 |
| skipped | 56209 | 53927 |

Skipped falls from 70.5% to 67.6% of 79,719 records. The "before" column is two records off the
committed Linux baseline (13213 pass, 2641 error).

## Records that ran before

None changed outcome.

## Newly run records

2,282 records in 374 files: 447 pass, 1,599 refused, 34 wrong, 202 error.

The other 7,272 of the 9,554 records that were skipped for these two reasons are still skipped,
now for a later cause: after `COPY` 3,296, after a failed write 1,314, not mapped 444, after
`load` 400, and others.

**Read the passes with care.** 18 of the 447 touch a file that SQL cannot open: 8
`statement error` with no expected message (`broken_parquet.test`, `parquet_list.test`) and 10
`statement maybe` (CSV fuzz cases). Any error passes them, so they say nothing about Parquet or
JSON. 41 of the 447 are `statement error` in all.

### Why records do not read files

Burrmill reads Parquet and JSON through `EngineBuilder`, never from SQL (`docs/sandbox.md`), and
the harness does not map a file named in SQL onto the builder. So `parquet_scan`, `read_json` and
friends are refused and a quoted path is an unknown table. These runs do not test the Parquet or
JSON readers.

### Refused (1,599)

| cause | records |
|---|---:|
| function Burrmill does not have | 756 |
| file table function | 334 |
| named argument to a table function | 149 |
| type `JSON` | 132 |
| other unsupported types (`VARIANT` and the rest) | 96 |
| other | 132 |

### Error (202)

| cause | records |
|---|---:|
| quoted path read as a table name | 130 |
| parse error | 23 |
| JSON path error (`$.c[*]` and the like) | 21 |
| binder error | 10 |
| plan error | 7 |
| malformed JSON | 5 |
| other | 6 |

### Wrong (34), by cause

Paths are under `test/sql/`. Causes were read from the SQL and checked with one-line probes,
not traced in the engine.

| cause | records | where |
|---|---:|---|
| Wildcard or recursive path (`$.*`, `$.**`, `$..b`) answers NULL or only one match | 10 | `json/scalar/test_json_path.test` 151 173 236 242 248 253; `test_json_path_quoted_keys.test` 13 29; `test_json_type.test` 220 225 |
| JSON pointer path (`/a/b`), literal or from a column, answers NULL | 9 | `json/scalar/test_json_extract.test` 34 49 64 74; `test_json_type.test` 138 145 161; `json/issues/issue14245.test` 7; `test_json_type.test` 153 (pointer in a list) |
| List of paths answers NULL | 3 | `json/scalar/test_json_extract.test` 135 140 146 |
| Empty path answers NULL, not the document | 1 | `json/scalar/test_json_path.test` 8 |
| Succeeds where DuckDB refuses a bad path or duplicate keys | 5 | `json/scalar/test_json_path.test` 129 200 208 217; `json_transform_case_insensitive_keys.test` 17 |
| `to_json` of a `DECIMAL` drops its scale (`0.5` for `0.50`) | 2 | `json/scalar/test_json_decimal_no_integer_digits.test` 20 38 |
| `to_json` of an unnamed row gives an object, not an array | 1 | `json/scalar/test_json_create.test` 377 |
| `->` with a quoted key answers where DuckDB gives NULL | 1 | `json/issues/issue13948.test` 22 |
| `WITH ORDINALITY AS _(ordinality)` returns one column, not two | 1 | `ordinality/ordinality_constant.test` 5 |
| `DESCRIBE` names an array type `FixedSizeList(3 x Int32)`, not `INTEGER[3]` | 1 | `types/nested/array/array_misc.test` 118 |
