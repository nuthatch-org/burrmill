# Vendored crates

The first two copies moved from 55.2.0 to 55.3.0 in #452. Upstream's sources are byte for byte
the same in the two releases for both crates, only the manifests' versions moved, so each change
carries over as it was.

## burrmill-parquet-source 55.3.0

DataFusion's `datafusion-datasource-parquet` 55.3.0 from crates.io, unchanged except for the
per-file metrics in `src/opener/mod.rs` and one field in `src/source.rs`. It has its own package
name, and `burrmill` takes it as `datafusion-datasource-parquet` by renaming the dependency, so
nuthatch gets the change without a `[patch]` of its own. Nothing else in
DataFusion depends on the crate, so no second copy of its types enters burrmill's graph; the bench's
stock arm, which pulls the umbrella `datafusion`, gets the upstream crate, as a control should.
Package name, description, repository and lib name changed, upstream's benches dropped. A
DataFusion bump must re-apply the change to the new release, or
drop this copy if upstream has an equivalent.

Upstream, `ParquetMorselizer::prepare_open_file` registers a fresh `ParquetFileMetrics`, a
`BaselineMetrics` and a `num_predicate_creation_errors` counter into the scan's one
`ExecutionPlanMetricsSet` for every file it opens. Nothing removes them, and the plan and every
partition's reader hold the set, so a scan held about 4.6 KB per segment until the plan dropped:
89 MB a scan at 15,108 segments.

The change:

- `src/opener/mod.rs`: a `PartitionMetrics` holding those three, made once per partition by
  `PartitionMetrics::new`, and a `partition_metrics` field on `ParquetMorselizer`.
  `prepare_open_file` clones them in place of the three registrations (upstream lines 733-736 and
  806-808), and the test builder sets the field. Each file still gets its own `ParquetFileMetrics`
  struct, sharing the partition's counters.
- `src/source.rs`: `create_morselizer` sets `partition_metrics`.

Also changed, for dictionary-encoded strings (`src/row_filter.rs`, `src/opener/mod.rs`,
`src/metrics.rs`): when the scan's reader evaluates row filters and every conjunct that reads a
string column reads nothing else, and every column chunk of the file is dictionary-encoded, the
opener has the reader return that column as `Dictionary(Int32, Utf8)`. Those conjuncts are
evaluated once per dictionary entry and taken by key (`pushdown_dictionary_batches` counts the
batches), and the projection casts the column back to its string type. Upstream's row filter
evaluates them per row on decoded strings. A DataFusion bump must carry this over or drop it.

Also added, for per-column decode metrics (`src/column_metrics.rs`, `src/push_decoder.rs`,
`src/opener/mod.rs`, one field in `src/source.rs`): `decode_time`, the time inside the reader's
decode calls (two clock reads a call); `compressed_bytes[col]` and `uncompressed_bytes[col]`, the
footer's column chunk sizes over the row groups the plan reads, counted once per file at open; and,
only when `ParquetSource::with_column_decode_sample(n)` is set, `sample_decode_time[col]` and
`sample_rows[col]` from decoding one row group in `n` a column at a time with the push decoder,
timing the decoder and not the read of its bytes. The columns are in the metric names because
`EXPLAIN ANALYZE` sums by name and drops labels. A DataFusion bump must carry this over or drop it.

What `EXPLAIN ANALYZE` loses: per-file rows of the parquet metrics. Counters and timings are
summed by name when it prints, so their totals are the same. The gauges are not:
`predicate_cache_inner_records` and `predicate_cache_records` are set per file, so a shared one
shows only the last file's value, and `scan_efficiency_ratio` adds the partition's running
`bytes_scanned` for every file, so it overstates. These are display only; no budget reads them.
The `filename` label now reads `(every file)`, and the baseline metrics' `end_time` is the
partition's, not the last file's.

## datafusion-expr 55.3.0

DataFusion's `datafusion-expr` 55.3.0 from crates.io, unchanged except for `src/expr_schema.rs`
and `enumerate_grouping_sets` in `src/utils.rs`.
Every DataFusion crate depends on it, so it cannot be renamed like the parquet source and is taken
by a `[patch.crates-io]` in the workspace manifest instead. That reaches this workspace only: nuthatch
gets upstream's crate unless it carries the same patch. The bench's stock DataFusion arm
gets the change too. Drop this copy when
upstream has the change, or re-apply it to the new release on a DataFusion bump.

Upstream, `Expr::to_field` formats the expression's schema name, then recurses into each
subexpression through `to_field`, which formats that one's name too, only for the caller to rename
the field. `get_type`, `nullable` and `metadata` on a function call go through `to_field` as well,
so type coercion pays for every argument's name. The change moves the walk into a private
`Expr::unnamed_field`, which recurses through itself and names nothing, and `to_field` names the
outermost field once. Window functions still get their name, through `WindowUDFFieldArgs`.

What a function sees that differs: argument fields reach `return_field` and `return_field_from_args`
with an empty name, where before each carried its own schema name. No function in DataFusion 55.2
or 55.3 keeps an argument's logical name past the outer rename. With it, fresh statements under
1,000 rows plan about 11% faster on the dialect corpus (geomean 1.78x DuckDB's p50 to 1.62x, Mac,
three interleaved pairs, at 55.2.0), and dialect parity is unchanged at 370 cases.

Upstream, `enumerate_grouping_sets` checks its 4,096 grouping-set cap only when `GROUP BY` has more
than one key, so `GROUP BY CUBE(c1, ..., cn)` alone expanded all 2^n sets at plan time, outside
the memory budget. The change applies the same cap to a lone `CUBE`, `ROLLUP` or
`GROUPING SETS`. burrmill refuses those before DataFusion plans too, so nuthatch, which gets
upstream's crate, is held to the cap as well.

## datafusion-physical-plan 55.3.0

DataFusion's `datafusion-physical-plan` 55.3.0 from crates.io, unchanged except for one condition
in `try_create_array_map` in `src/joins/hash_join/exec.rs`. It is reached by a `[patch.crates-io]`
in the workspace manifest, like `datafusion-expr`, so the patch reaches this workspace's build and
not nuthatch's, and the bench's stock DataFusion arm gets upstream's crate.

Upstream builds the direct-indexed `ArrayMap` for a single integer join key only when the key
range is under `perfect_hash_join_small_build_threshold` (1,024 slots) or the build keys are dense
enough (`perfect_hash_join_min_key_density`, 0.15). A collected build whose keys are sparse over a
bounded range therefore keeps the chained hash map. TPC-H Q9 joins the 108.8K `part` rows named
like `%green%` to 59.99M `lineitem` rows on `l_partkey`: the keys span 1..2,000,000, one key in
eighteen is present, and every output partition probes the collected table. Hashing and probing a
hash map took 874 ms of `join_time` summed over the eight partitions at SF10; a direct table of
2,000,001 `u32` slots (8 MiB) answers the same lookup with one indexed load.

The change: a `CollectLeft` build keeps `ArrayMap` eligibility when the slot array is at most 16
MiB (`SPARSE_COLLECT_LEFT_BYTES`) whatever its density. Partitioned builds keep the density test,
because one sparse slot array per partition would multiply the key range's memory by the partition
count. A build whose keys are sparse over the full `orderkey` range stays on the hash map: 60M
slots would be 240 MiB. NULL semantics are unchanged: `try_create_array_map` already declines the
direct map under `NullEqualsNull` when the build holds a NULL, and under `NullEqualsNothing` its
probe skips NULL keys and the build omits them. A DataFusion bump must carry this over or drop it.

`Cargo.toml` gains `vendor/datafusion-physical-plan` in the workspace `exclude` and the patch
entry.
