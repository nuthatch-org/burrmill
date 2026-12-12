# Which lineitem columns the Q9 and Q10 decode time goes to (SF10, 2026-12-12)

The lineitem scan is 2.64 s of Q9's 7.34 s CPU and 1.52 s of Q10's 4.34 s (`reprofile-sf10-2026-12-11.md`). This
PR makes `EXPLAIN ANALYZE` say where the scan's decode time goes; this note reads it for Q9 and Q10. No scan change is in this PR.

## What the scan now reports

Always: `decode_time` (time inside the reader's decode calls, summed over partitions), and per column read
`compressed_bytes[col]`, `uncompressed_bytes[col]` (footer chunk sizes over the row groups the scan reads).
Only when asked (`Engine::set_column_decode_sample(n)` or `BURRMILL_COLUMN_DECODE_SAMPLE=n`): `sample_decode_time[col]` and
`sample_rows[col]`, from decoding one row group in `n` of each file one column at a time, timing the decoder alone, not
the read of its bytes. The reader decodes all columns of a batch in one call, so a per-column time can only come from the
sample. The sample ignores the row filter, so it is the cost of the whole column. Both Q9 and Q10 read lineitem with no row filter (`pushdown_rows_matched=0`).

## Method (measured)

Branch head (see PR) on main `0beaa83`, `burrmill-bench` release, SF10 Parquet at `~/burrmill-orchestra/data/tpch/sf10`, 8 threads, 2 GiB.
Shared 32-core host, **load1 about 10.2 at the start of the run**.

```
BURRMILL_COLUMN_DECODE_SAMPLE=4 DIR=... THREADS=8 BUDGET=2147483648 RUNS=3 QUERIES=9,10 ENGINE=burrmill ANALYZE=1 burrmill-bench tpch
python3 -I table.py analyze-q9-q10.txt
```

Raw output: `column-decode-q9-q10-2026-12-12/analyze-q9-q10.txt`. A sample of 1 in 4 row groups covered 16.36 M of lineitem's 59.99 M
rows, so sampled times are scaled by 3.667 to the whole scan. The scaled sum is within 15% of `decode_time` for Q9 and within 5% for Q10,
so the shares below are the scan's, to about that precision. One pass, so the per-column figures carry the host's noise (the same column reads 9.0 and 10.7 ns/row in the two queries).

## Q9 lineitem: `decode_time` 2.52 s, scaled column sum 2.15 s

| column | sampled ms | scaled ms | share | ns/row | compressed MB | uncompressed MB |
|---|---:|---:|---:|---:|---:|---:|
| l_extendedprice | 147.5 | 541 | 25% | 9.0 | 415 | 576 |
| l_partkey | 138.5 | 508 | 24% | 8.5 | 413 | 589 |
| l_suppkey | 120.3 | 441 | 21% | 7.4 | 282 | 406 |
| l_orderkey | 90.8 | 333 | 16% | 5.5 | 160 | 227 |
| l_quantity | 50.2 | 184 | 9% | 3.1 | 45 | 45 |
| l_discount | 38.5 | 141 | 7% | 2.4 | 30 | 30 |

## Q10 lineitem: `decode_time` 1.36 s, scaled column sum 1.30 s

| column | sampled ms | scaled ms | share | ns/row | compressed MB | uncompressed MB |
|---|---:|---:|---:|---:|---:|---:|
| l_extendedprice | 175.2 | 642 | 49% | 10.7 | 415 | 576 |
| l_orderkey | 96.0 | 352 | 27% | 5.9 | 160 | 227 |
| l_discount | 44.4 | 163 | 13% | 2.7 | 30 | 30 |
| l_returnflag | 38.5 | 141 | 11% | 2.4 | 15 | 15 |

(`tables.txt` in the run directory has the full output of `table.py`, with MB/s.)

## What it says

- **Measured:** four columns decide it. In Q9 `l_extendedprice`, `l_partkey`, `l_suppkey` and `l_orderkey` are 85% of the scan's column time (1.82 of 2.15 s);
  in Q10 `l_extendedprice` and `l_orderkey` are 76% (0.99 of 1.30 s). The 8-byte columns cost 5.5 to 10.7 ns a row; the small columns 2.4 to 3.1 ns.
- **Measured:** the three wide columns decode at about 0.9 to 1.2 GB of uncompressed bytes per core-second (Q9), `l_orderkey` at 0.7 GB. The small columns are 0.2 GB/s, so their cost is per row, not per byte.
- **Measured (footer, file 1, DuckDB's `parquet_metadata`):** every lineitem chunk is Snappy; the INT64 columns list `PLAIN, RLE, RLE_DICTIONARY`, at 6.9 (`l_extendedprice`), 6.9 (`l_partkey`), 4.7 (`l_suppkey`) and 2.7 (`l_orderkey`) compressed bytes a row, row groups of about 113,600 rows.
- **Inferred, not checked:** the PLAIN pages next to a dictionary are the sign of a dictionary that overflowed and fell back, so those columns pay Snappy plus a dictionary gather on part of their pages. An earlier Q6 profile (this repo's notes, not re-run here) put dictionary gather at 25%, Snappy at 21% and INT64 to Decimal128 widening at 10% of Q6's decode, all in the unvendored parquet 59.3.3.

## Proposed next change (not in this PR)

Re-run Q6, Q9 and Q10 with the sample and fork the INT64 path of parquet 59.3.3 for the four wide columns: decode a dictionary-then-PLAIN chunk
page by page without materialising the dictionary-gathered values twice, and widen INT64 to Decimal128 in the same pass (a `[patch]`, so a `Cargo.lock` change and a vendor entry).
Its test is this note's table: `sample_decode_time[l_extendedprice]`, `[l_partkey]`, `[l_suppkey]` and `[l_orderkey]` must fall, and `decode_time` with them. The ceiling is the share above:
those four are 1.82 s of Q9's 7.34 s CPU and 0.99 s of Q10's 4.34 s. A row filter in the reader is not the cut: neither query filters lineitem alone, and reader row filters made Q6, Q7 and Q19 slower when tried (this repo's notes).

## Counter overhead (measured)

`overhead.txt`: the main and branch release binaries alternated, order flipped each round, Q6 and Q9, best of 5 inside each run, 4 rounds,
sample off. Load1 8.7 to 11.6 across the rounds, so two rounds (the 2nd's main run and the 3rd) were disturbed (Q6 348 to 380 ms for both binaries) and are not used.

| | Q6 ms (runs) | Q9 ms (runs) |
|---|---|---|
| main | 210, 213 | 963, 965 |
| branch | 214, 218, 219 | 999, 960, 968 |

Best of the undisturbed runs: Q6 210 main, 214 branch (+2%); Q9 963 main, 960 branch (-0.3%). The Q6 and Q9 differences are inside the spread of
either binary (Q6 branch 214 to 219, Q9 branch 960 to 999), so the counters cost no more than the noise at this load. The counters are two clock reads per
decoder call and one footer walk per file, not per batch of rows.
