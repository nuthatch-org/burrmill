# Dictionary group keys (part 2 of #555): tried, slower, not merged

Docs only. **No code change and no speedup is claimed.** Part 1 (#555) keeps dictionary-encoded Parquet
strings as dictionaries through a filter. Part 2 was to carry them into a `GROUP BY` and hash ids in
place of strings. I built it, it passed, and it made Q1 slower, so this PR records the measurements
and leaves `crates/` alone. Every number is **measured** unless it says otherwise.

## What was built (not in this PR)

A physical rule, placed after `DictionaryFilters`, for an `AggregateExec` (Partial + Final, or Single)
whose group key is a bare `Utf8View` column that reaches the scan through only filters, projections
that pass it along, and the cancel wrapper:

- the scan reads the column as `Dictionary(Int32, Utf8)` (`ParquetSource::with_dictionary_strings`);
- a projection under the aggregate maps each batch's keys to codes from one statement-wide table, one
  lookup per dictionary entry (so batches, partitions and dictionaries that differ still agree);
- the aggregate groups by the code. The table holds 65,536 values; a value that finds it full groups
  as `(overflow code, string)` in a second key column, so memory stays bounded and a column of more
  distinct values still gives the right answer; a null key has a null code and string;
- a projection above the final aggregate decodes back to `Utf8View`.

Correctness (measured): a test with a null group, a 70,000-value column (past the table's capacity,
every value twice), a key an aggregate also reads, a function of the key and a join passed;
`burrmill-bench tpch` at SF1, 8 threads, 2 GiB, DuckDB 2.0.1 CLI: **22 the same as DuckDB, 0 refused,
0 different**. The sqllogictest suite was not run on it: the numbers below stopped the work first.

## Result: Q1 at SF10 is slower

Same session, 8 threads, 2 GiB budget, data `~/burrmill-orchestra/data/tpch/sf10`, interleaved
base/experiment invocations of `RUNS=6`, the first run of each dropped, so 5 warm runs each.
**Load1 was 8.7 to 11.2 throughout** (the host was busy; the files give the load before each
invocation), so absolute times are inflated and only the pairs mean anything.

| Q1, SF10 | median ms (measured) | range ms | invocations | load1 |
|---|---:|---:|---:|---|
| origin/main | 618 | 579 to 689 | 8 x 5 runs | 8.7 to 11.2 |
| with the rule | 747 | 676 to 866 | 8 x 5 runs | 8.7 to 11.2 |
| DuckDB 2.0.1 CLI (earlier, same session) | 383 | 361 to 409 | 1 x 5 runs | 8.5 |

In every one of the 8 pairs the rule was slower (pair medians 709 to 792 ms against 610 to 637 ms),
which is 1.9x DuckDB against 1.6x for main. CPU time (user+sys, 8 runs plus start-up, three
interleaved triples, load1 10.4 to 12.5): main 40.1, 38.3, 38.2 s; the rule 43.6, 44.6, 44.0 s; the
rule without the overflow column 40.2, 40.6, 41.3 s.

`EXPLAIN ANALYZE`, two runs summed over partitions: the partial aggregate's `elapsed_compute` went
from 2.02 s to 2.33 s, the new projection that makes the codes cost 0.49 s, and the filter and
the projection under it saved about 0.1 s together.

Q3 and Q10 are not touched: their group keys are not strings read straight from a scan (Q3's are
integers and a date, Q10's come out of a join), and `EXPLAIN` of both has no `dictionary_key` node
(measured, SF1 plan). Their timings in `q1-q3-q10-sf10-times.txt`, both arms, are the same plan run
twice, so the difference there is the noise of that host: Q3 median 414 ms (372 to 478) for main
and 537 ms (388 to 783) for the same plan with the rule, Q10 727 ms (577 to 1016) and 713 ms (585 to
961); DuckDB 450 ms and 564 ms.

## Why it does not pay (inferred from the numbers above)

- Q1 has four groups, and a `Utf8View` key of one or two bytes is inline in its view, so hashing and
  comparing it costs little more than an `Int32`. A `GROUP BY` the engine hands to DataFusion's
  `GroupValues` has no way to take a dictionary's ids directly, so the ids have to be made first, and
  making them is a pass over the rows that costs about what it saves.
- Variant without the overflow column (wrong past 65,536 distinct values, so not a candidate): as
  first written its CPU was 0.3% to 8% above main's in the three triples above. With a fast path
  for a batch without nulls it was 1.0% to 3.4% under main's in three further interleaved pairs, in a
  noisier window (load1 13.5 to 14.3, CPU 36 to 62 s for the same work). That is the ceiling of this
  design on Q1, and it is inside the noise.
- The profile's "key hashing is a large share of Q1" in `scan-profile-decode-2026-12-09.md` was
  inferred from a 12-frame gdb sample; this experiment does not support it for Q1's keys.

## What would change the answer (guessed, not tried)

A group-by that hashes dictionary ids itself needs a `GroupValues` that DataFusion lets a rule
supply, or a fork of `datafusion-physical-plan`'s aggregate. Neither is a small change, and the
ceiling above says the gain on Q1 is small. A high-cardinality dictionary key (many distinct values
per batch) would pay the cost of the table without the saving.

The experiment is kept outside the repository: the full version as a patch against origin/main
(`dae940a`) and the variant without the overflow column, under `~/orchestra/leads`.

## Files

- `dictionary-group-keys-2026-12-10/q1-q3-q10-sf10-times.txt`: each warm-up and run, per arm and
  query: `arm Qn burrmill_ms|duck_ms <ms> load1=<before the invocation>`. Six runs per invocation,
  the first of each is the warm-up and is not in the medians.
- `dictionary-group-keys-2026-12-10/q1-sf10-pairs.txt`: Q1 only, the eight interleaved pairs:
  `arm pair burrmill_ms load1`.
