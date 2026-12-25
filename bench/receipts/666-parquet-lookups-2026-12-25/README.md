# Parquet lookups and long IN lists (#666), 2026-12-25

`base` is main at `d725a7a`, `new` this change, both `cargo build --release -p burrmill-cli`.
ClickBench `hits.parquet` (about 100 M rows, 226 row groups), 8 threads, `--memory` 8 GiB, n=10,
base and new alternated. Cold evicts the file with `posix_fadvise(DONTNEED)` before each run; it is
not a dropped page cache. The machine was shared, with a one-minute load of roughly 25 to 45, so wall times move
between runs (the point lookup's warm base median is above its cold one). Compare CPU as well.

- point lookup: `SELECT * FROM raw WHERE UserID = 29651974463763093`
- IN list: `SELECT count(*), min(URL), max(Title), sum(UserID % 1000) FROM raw WHERE CounterID IN (1055, 1072, 1099, 1158, 1187, 1275, 1313, 1445, 1499, 1651, 1661, 1806, 1850, 1886, 1997, 2013, 2032, 2047, 2122, 2145, 2180, 2222, 2238, 2284, 2285)`

| query | cache | build | median ms | outliers | median ms without outliers | median CPU s | peak RSS MB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| point lookup | cold | base | 15,963 | 0 | 15,963 | 64.85 | 1486 |
| point lookup | cold | new | 744 | 1 | 669 | 1.0 | 275 |
| point lookup | warm | base | 24,621 | 0 | 24,621 | 78.08 | 1431 |
| point lookup | warm | new | 971 | 1 | 963 | 0.98 | 293 |
| IN list of 25 | cold | base | 11,138 | 0 | 11,138 | 48.38 | 773 |
| IN list of 25 | cold | new | 2,289 | 0 | 2,289 | 4.46 | 299 |
| IN list of 25 | warm | base | 5,560 | 0 | 5,560 | 34.16 | 780 |
| IN list of 25 | warm | new | 1,101 | 0 | 1,101 | 2.5 | 304 |

Answers match between the builds (SHA-256 of the sorted output lines, in the JSON files).

The hotspot is the scan's decode: Snappy, page buffers and `from_utf8`, which lead the #665 profile
(#675). Not measured: heap allocations and instruction counts (`perf` is refused on this host).

## Where the lookup rule costs

A column of many values with one heavy value qualifies too. 10 M rows, a dictionary-encoded column
where half the rows are 7 and the rest spread over 5,000 values, two text columns read beside it:
`WHERE skew = 7` took 1.61 to 1.71 s of CPU before and 1.74 to 1.92 s after (3 runs, twice).

## Other plans

`pushdown_rows_pruned` from `EXPLAIN ANALYZE` changed from zero to non-zero, or back, in none of
ClickBench's Q1 to Q28, Q30 to Q32 and Q36 to Q43, nor TPC-H's 22 at SF10. Q29 was not run; Q33 to
Q35 were refused for memory at 7 GiB.
