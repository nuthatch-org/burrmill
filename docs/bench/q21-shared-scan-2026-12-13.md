# Q21: one lineitem decode for the two reads that match (2026-12-13)

`SharedScans` (`crates/burrmill/src/df/sharedscan.rs`) runs last among the physical rules that move filters. A `FilterExec` over a Parquet scan that another `FilterExec` over a scan matches (same files, same columns, same static filter, same filtered output) becomes a `SharedScanExec`. The first of the group polled for a partition decodes it without the scan's dynamic filters, keeps each batch in a buffer charged to the memory pool, and applies its own dynamic filter to the rows it passes on. A later one takes the buffer instead of reading the files. Nothing names a table or a query.

In Q21's plan on main (after #433's KeysFirst) `lineitem` is read three times. The first and third read `l_orderkey, l_suppkey, l_commitdate, l_receiptdate` under `l_receiptdate > l_commitdate`. The first holds the joins' dynamic filters as a row filter and keeps 734.5 K of 59.99 M rows; the third keeps 37.9 M. `EXPLAIN ANALYZE` on main gives `decode_time` of 2.49 s for the first, 1.12 s for the third and 0.82 s for the second (a read of two columns with no static filter, which does not match), summed over threads at load 9 to 12. After: the first and third are `SharedScanExec`, `shared_drove=8` and `shared_read=8`.

The brief's pool peak of 1,669 MiB is main before KeysFirst; on main now it is 228 MiB.

## Measured (SF10 Parquet, `~/burrmill-orchestra/data/tpch/sf10`, 8 threads, 2 GiB budget, 32-CPU host shared with other jobs)

`run.py` in this directory: per round, alternating main and branch, CPU is `getrusage` of the bench process, (a 4-run process minus a 1-run process) / 3, so it excludes data setup; wall is the best of the 4 runs; pool peak is the bench's "pool held at most". 5 rounds, load1 10.0 to 13.0 (`ab-5-rounds.txt`):

| | CPU per run (s) | wall (ms) | pool peak (MiB) |
|---|---|---|---|
| main (81d6ad5) | 6.66 to 7.01, median 6.80 | 1,011 to 1,073, median 1,021 | 228 |
| branch | 4.61 to 5.34, median 4.86 | 697 to 831, median 728 | 809 |

An earlier 5-round run of the build before the cap was set to its final value (load1 8.6 to 9.8, same method) gave CPU 4.92 to 5.68 (median 5.07) against main 6.79 to 7.15 (median 6.97), wall 732 to 884 against 1,023 to 1,085.

Process peak RSS (single run, ANALYZE off, `ENGINE=both`): main 735 MiB, branch about 1,350 MiB. DuckDB 2.0.1 CLI in the same session (`DUCKDB=... RUNS=5 ENGINE=duckdb`, `duckdb-2.0.1.txt`, load1 about 9): 770 ms best of 5, peak RSS 2,390 MiB; its CPU was not measured. The answer is the same as DuckDB's (`ENGINE=both`, `same`).

The buffer is what the branch costs: the pool peak goes from 228 to 809 MiB, which is the 37.9 M kept rows (about 580 MiB) beside the joins' tables.

## The buffer and the pool

A group keeps at most three eighths of the pool, and keeps nothing once the pool as a whole is half full; a driver that cannot keep a batch drops what it has kept, and the others read the files as before. A later read that comes while the driver is running, or after the buffer is spent or the driver stopped early, reads the files too. The charge is a pool reservation, so the pool's budget is never exceeded.

Not done: the buffer is not given back when another operator asks the pool for more. A statement whose other operators need more than the pool less the buffer is refused where it would have run. In a test with a 48 MiB budget and non-spilling partitioned joins that needed about 35 MB, the statement ran without the rule and was refused with it. Giving the buffer back needs a hook in the pool's refusal path scoped to one pool, or spilling the buffer; neither is here.

## Answers and checks

`burrmill-bench tpch` Q21 at SF10 against DuckDB 2.0.1: same. `two_reads_of_one_table_decode_once` in `crates/burrmill/src/df/sharedscan.rs` has the Q21 shape on a generated table, with the metrics of the shared read. The full `yatr run --agent ci` result is in the PR.
