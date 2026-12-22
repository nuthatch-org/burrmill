# Checking the seven ClickBench differences

Measured on the fastest warm CSVs from [#634](https://github.com/nuthatch-org/burrmill/pull/634)
with DuckDB CLI 2.0.1 and the full 99,997,497-row file. Both engines passed
all ten positions in each query. **No unexplained differences remained.**

| Queries | Measured difference |
| --- | --- |
| Q22 | Same rows and multiplicities, different order within a tie |
| Q25 | Different selection at the EventTime cutoff |
| Q32, Q39–Q42 | Different selection within tied counts at the window boundary |

DuckDB ranks the full answer before OFFSET and LIMIT. For position *i*
after the offset, the checker consumes one copy of the exact projected row
from the tie spanning rank *offset + i*. This enforces the number of slots
each tie occupies, even if OFFSET and LIMIT cut the same tie. For Q25 the
same phrase can occur at different times, so each timestamp has its own
inventory. A deliberately corrupted Q22 row with count −1 was rejected.

## Run locally

Run `python3 docs/bench/check_clickbench.py --test` for the small tests.
For the full check, follow the [report's setup](https://github.com/nuthatch-org/burrmill/blob/4319443e6128cac0c95871dc0d3990cae9e1618f/docs/bench/clickbench.md)
and run its driver in a fresh directory, redirecting stdout to `results.jsonl`.
Keep the CSVs, queries.sql and hits.parquet together there. With DuckDB
2.0.1 on PATH, run `python3 /path/to/docs/bench/check_clickbench.py` there.
For archived trials put the matching `clickbench-trials.csv` there instead.
The log alone cannot reconstruct the original answers. Fresh runs can
select different peers and may produce identical outputs.
