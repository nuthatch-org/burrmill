# Q7 and Q19 at SF10: what the `lineitem` reader spends beyond the predicate (2026-12-12)

Brief 3 of `reprofile-sf10-2026-12-11.md`: 2.4 s of CPU in each of Q7 and Q19 is in the reader outside
`row_pushdown_eval_time`, on scans that keep 0.2% and 0.005% of rows. Docs only; the one code try below is not in this PR.

## Method (all measured)

- Build: `CARGO_PROFILE_RELEASE_DEBUG=line-tables-only cargo build --release --locked -p burrmill-bench` on main at 6c560be.
- Sample: `DIR=~/burrmill-orchestra/data/tpch/sf10 THREADS=8 BUDGET=2147483648 bash docs/bench/gdb-sample.sh <q> 25 <out>`, folded with
  `python3 -I docs/bench/gdb-fold.py`. 25 gdb attaches over a 40-run loop, 12 frames deep, parked threads dropped.
  Q7: 142 stacks (`reader-sample-q7-sf10-2026-12-12.folded`), Q19: 155 (`reader-sample-q19-sf10-2026-12-12.folded`).
- Load average 8 to 12 on the machine's cores throughout (other jobs running).

## The sample

Share of non-parked stacks with the frame anywhere in the 12 deepest frames (a stack can count in more than one row; `other` has none of them):

| frame | Q7 | Q19 |
|---|---:|---:|
| snappy `decompress` | 38 of 142 (27%) | 41 of 155 (26%) |
| `read_mask_batch` / row-selection iteration | 25 (18%) | 30 (19%) |
| dictionary / RLE `get_batch_with_dict` | 19 (13%) | 10 (6%) |
| `arrow_select` take/filter | 15 (11%) | 13 (8%) |
| allocator / memset | 12 (8%) | 12 (8%) |
| row-filter evaluation | 9 (6%) | 10 (6%) |
| join hash probe | 16 (11%) | 2 (1%) |
| other | 22 | 42 |

So the 2.4 s is mostly page decompression of every page of the five (Q7) read columns, plus walking the row selection, not the predicate.

## Is it decoding the filter columns for all 60 M rows? Mostly no

From `ANALYZE=1` on main (one run; a second run read 67.2 M), Q7's `lineitem` scan: `predicate_cache_records` 29.79 M and `predicate_cache_inner_records` 77.73 M. The
predicate is `l_shipdate` range (kept about a half of the rows), then `l_suppkey`'s join filter, then `l_orderkey`'s. Only the first conjunct
decodes all 60 M rows; the others already run over the survivors of the ones before. A 0.2% survivor set is spread over nearly every page
(page-index pruning 0 of 3.17 K pages), so every page of every read column is still decompressed.

## The try: order conjuncts by footer selectivity (not kept)

A `keep_shares` estimate (static conjunct: `cardinality::selectivity`; a join's filter: build rows over the key column's ndv from the footers)
sorted the row-filter's conjuncts most selective first, after the existing small-builds-first rule. Same-session, best of 5, 8 threads, 2 GiB, SF10,
DuckDB 2.0.1 CLI in the same run, load 8 to 12, answers the same as DuckDB for both queries:

| Q | DuckDB ms | main ms | reordered ms |
|---|---:|---:|---:|
| 7 | 386 / 343 | 563 | 819 |
| 19 | 277 / 284 | 431 | 752 |

(DuckDB column: the two runs, one beside each binary. Runs were back to back per binary, not interleaved; an earlier interleaved Q7 x3 pair gave 586/594 for main and 843/859 for the reordered build.)
Both are slower. `row_pushdown_eval_time` (one `ANALYZE=1` run each, main then reordered): Q7 0.51 s to 4.24 s, Q19 0.55 s to 5.64 s.
`predicate_cache_inner_records` went 67.2 M to 77.7 M in Q7 and 118.2 M to 103.0 M in Q19, so the reordering did spare some decode in Q19 and did not repay
what a hash-lookup join filter costs evaluated first on every row, against the dictionary-answered `l_shipmode` and `l_shipinstruct` conjuncts that stay ahead of it on main. Selectivity alone is the wrong key; evaluation cost per row matters, and
the cheap static conjuncts should stay first. Not tried: ranking by selectivity per unit cost, because the sample puts the gap outside the filter's order.

## What would move it (inferred, untried)

- Cut decompression: the reader inflates every page of every read column. Only a fix in the reader that skips a page's decompress when the selection leaves
  it empty helps, and with survivors in nearly every page that rarely holds; a smaller page size at write time is not ours.
- Row-selection walk (`read_mask_batch`, 18%): a sparse selection is a long list of short ranges; a bitmap path in the reader is in unvendored parquet 59.3.3, so it needs a `[patch]` fork.
