# ClickBench on the full hits file

## Measured results

Burrmill refused eight queries. Of the 28 ordered matches, 23 took longer
in Burrmill. Q30, the wide set of sums, had the largest gap at **27.97×**.
Seven other results differed in order or row selection.

Refusals come first, followed by differences, then ordered matches from
largest to smallest Burrmill/DuckDB time ratio. A dash means no answer.
For the memory failures, Burrmill reported that spilling was disabled.
The 1792 MB figure is the budget in its error message.
The CLI has since gained `--spill`; [the six memory refusals](#the-six-memory-refusals-with---spill) all answer with it.

| Query | Burrmill ms | DuckDB ms | B/D | Answer |
|---|---:|---:|---:|---|
| Q17 | — | 2010.67 | — | Out of Memory Error (1792.0 MB) |
| Q18 | — | 1673.01 | — | Out of Memory Error (1792.0 MB) |
| Q19 | — | 4725.33 | — | Out of Memory Error (1792.0 MB) |
| Q28 | — | 1747.15 | — | Invalid function ‘strlen’ |
| Q29 | — | 14301.73 | — | Invalid function ‘strlen’ |
| Q33 | — | 3260.76 | — | Out of Memory Error (1792.0 MB) |
| Q34 | — | 3818.08 | — | Out of Memory Error (1792.0 MB) |
| Q35 | — | 3992.80 | — | Out of Memory Error (DiskManager is disabled) |
| Q32 | 1356.75 | 828.03 | 1.64× | rows differ |
| Q40 | 404.16 | 252.81 | 1.60× | rows differ |
| Q22 | 1612.15 | 1181.41 | 1.36× | order differs |
| Q25 | 654.99 | 481.29 | 1.36× | rows differ |
| Q39 | 173.31 | 143.09 | 1.21× | rows differ |
| Q42 | 91.18 | 126.34 | 0.72× | rows differ |
| Q41 | 80.55 | 124.94 | 0.64× | rows differ |
| Q30 | 4375.83 | 156.42 | 27.97× | match |
| Q24 | 3986.43 | 1392.25 | 2.86× | match |
| Q36 | 990.47 | 399.47 | 2.48× | match |
| Q23 | 4736.53 | 1972.78 | 2.40× | match |
| Q10 | 1560.79 | 819.91 | 1.90× | match |
| Q15 | 2803.28 | 1543.99 | 1.82× | match |
| Q9 | 1457.37 | 818.08 | 1.78× | match |
| Q27 | 1315.76 | 756.15 | 1.74× | match |
| Q3 | 291.02 | 173.58 | 1.68× | match |
| Q26 | 644.81 | 385.67 | 1.67× | match |
| Q16 | 1598.17 | 958.56 | 1.67× | match |
| Q7 | 329.98 | 199.71 | 1.65× | match |
| Q37 | 295.69 | 180.11 | 1.64× | match |
| Q14 | 1593.93 | 973.30 | 1.64× | match |
| Q13 | 1198.65 | 758.83 | 1.58× | match |
| Q31 | 1076.65 | 686.98 | 1.57× | match |
| Q5 | 638.26 | 407.31 | 1.57× | match |
| Q4 | 305.35 | 207.58 | 1.47× | match |
| Q6 | 1250.97 | 1103.63 | 1.13× | match |
| Q11 | 326.07 | 290.91 | 1.12× | match |
| Q38 | 181.87 | 165.16 | 1.10× | match |
| Q12 | 350.91 | 319.67 | 1.10× | match |
| Q21 | 1282.41 | 1169.72 | 1.10× | match |
| Q20 | 173.92 | 202.13 | 0.86× | match |
| Q43 | 71.73 | 122.11 | 0.59× | match |
| Q2 | 67.37 | 132.00 | 0.51× | match |
| Q1 | 50.30 | 104.13 | 0.48× | match |
| Q8 | 96.45 | 204.85 | 0.47× | match |

## The six memory refusals with `--spill`

Measured on 2026-12-24 with `burrmill q --spill DIR --threads 8 --memory 2147483648` (a build
of the commit that added the flag) against DuckDB 2.0.1 at `threads=8`, `memory_limit='2GiB'` and
a `temp_directory` on the same disk, over the same hits.parquet and SQL as above. All six
answered, none of 66 Burrmill runs failed (timed, warm-up, `EXPLAIN ANALYZE` and an earlier
round), and each left the spill directory empty. Burrmill still takes longer on all six.

Times are seconds over five warm runs, the engines alternating run by run, after one warm-up.
The same host was loaded (one-minute load 24 to 38), and single runs swung up to 5x, so read
the minimum as the least disturbed run and small ratios as unreliable.

| Query | Burrmill min / median / max | DuckDB min / median / max | B/D of minima | Burrmill spilled GiB | Peak on disk GiB, Burrmill / DuckDB | Answer |
|---|---:|---:|---:|---:|---:|---|
| Q33 | 13.0 / 25.4 / 69.5 | 3.6 / 6.0 / 19.8 | 3.60× | 7.13 | 7.09 / 3.11 | valid, ties differ |
| Q19 | 9.9 / 13.6 / 22.7 | 5.2 / 7.6 / 20.0 | 1.90× | 2.60 | 2.58 / 3.26 | match |
| Q17 | 3.8 / 4.2 / 5.1 | 2.0 / 2.6 / 3.0 | 1.86× | 1.33 | 1.32 / 0.60 | match |
| Q34 | 6.7 / 7.6 / 39.4 | 4.2 / 5.0 / 20.9 | 1.61× | 3.83 | 3.81 / 3.66 | match |
| Q18 | 2.8 / 3.1 / 5.3 | 1.8 / 2.5 / 3.4 | 1.54× | 0.85 | 1.26 / 0.57 | valid, any ten groups |
| Q35 | 8.1 / 15.6 / 35.5 | 6.7 / 11.5 / 16.2 | 1.21× | 3.80 | 3.82 / 3.83 | match |

Spilled GiB is the sum of `spilled_bytes` in one `EXPLAIN ANALYZE` of the query. Peak on disk is
the largest size the temporary directory reached, sampled every 100 ms; DuckDB's total bytes
written were not measured. Each Burrmill row, in every run, was checked to be a group of DuckDB's
full result with the same aggregates, ten distinct rows per run. Q33 has many groups with the
same count and Q18 no `ORDER BY`, so their rows differ between runs and engines; Q33's counts
matched DuckDB's in order. The other 37 queries were not run with `--spill`, which can change
plans.

## Answer checks

Measured by comparing the fastest warm CSV from each engine in row order,
ignoring headers, normalizing the timestamp separator and allowing 1e-12
relative error for floating-point values. Q22 swapped two rows with count 7.

For Q25, Q32 and Q39–Q42, a separate DuckDB check ranked the full results
before LIMIT and OFFSET. For each tie, the eligible range runs from
`rank()` through the cumulative row count including peers. After retaining
ranges overlapping the requested ten positions, `EXCEPT ALL` found zero
Burrmill rows outside that set for each query. Q25 sorts by time only,
with four hits in the first second and eight in the next. The other five
queries returned identical sequences of counts across engines.

**Inference:** ties explain these differences. The check tests membership
with multiplicity across the window, so the table keeps the differences
visible and excludes them from the ordered match count.

## How to read the measurements

Measured on 2026-12-21 on a shared Core i9-13980HX host with 32 logical CPUs
and 62 GiB RAM. One-minute load before each invocation ranged from 8.5 to 37.4
(median 16.1). Other work on this host makes small gaps unreliable. Burrmill release build at `848e930` and DuckDB CLI
2.0.1 (`8d78114e90`) each used eight threads and a 2 GiB engine memory
limit. This setting does not cap process RSS. The engines ran sequentially,
Burrmill first for each query.

The [driver](clickbench.py) reads the [43 DuckDB statements](https://github.com/ClickHouse/ClickBench/blob/ff9725fc4631d5e17f8af11cb9ab1864c915d170/duckdb/queries.sql)
in file order. Run it in a scratch directory with that file as `queries.sql`,
[the original hits.parquet](https://datasets.clickhouse.com/hits_compatible/hits.parquet)
and both executables on PATH. Redirect stdout to `results.jsonl`. The file
fit locally (993 GiB free before download, 14,779,976,446 bytes downloaded,
99,997,497 rows). Neither engine imported it. A CTE converts epoch days and
seconds to the date and timestamp columns expected by the SQL. Both read
directly from the same local Parquet file.

Times are wall-clock milliseconds including CLI startup, binding, query
execution and CSV output. Warm means one discarded warm-up
followed by five fresh processes sharing the OS file cache. The table shows
each engine's minimum of five. A failure ends that engine's trials for the
query. The [trial log](clickbench-trials.csv) includes warm-ups as trial 0.

## Range reads outside the timing loop

Measured with `burrmill q 'SELECT COUNT(*) FROM hits'` against the HTTPS URL
above, the public endpoint answered a Range GET with **200 OK**. Burrmill
required 206 Partial Content and refused the response. It accepted zero
Parquet bytes. The socket received 10,434 bytes including TLS and headers
(sum of positive TCP receive lengths in strace). The server advertised the
whole file. Its actual body bytes sent before disconnect are unknown.

Followed up on 2026-12-23. `curl`, without Burrmill, showed that the first Range
GET after a HEAD of that URL is answered 200, on a new connection too, and the
Range GET after it 206. A Range GET with no HEAD before it got 206. **Inferred:**
the HEAD's cache miss at Cloudflare does this. The CLI now asks once more on a
200 and leaves that response's body unread. With temporary logging in the CLI,
`COUNT(*)` then returned 99,997,497 from one HEAD and three GETs (one answered
200), reading 2,504,852 body bytes. The `AdvEngineID <> 0` count returned 630,500
from one HEAD and 216 GETs (one answered 200), reading 3,446,382 body bytes.
These counts exclude headers and whatever the server sent of the 200 before the
connection closed.

As a separate control, a loopback HTTP server served ranges from the downloaded
file and counted response bodies. Q1 returned 99,997,497 after two GETs
(2,504,852 bytes). Q2 returned 630,500 after 215 GETs (3,446,382 bytes).
These counts exclude HEAD and headers.
