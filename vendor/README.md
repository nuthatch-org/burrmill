# Vendored crates

Both copies moved from 55.2.0 to 55.3.0 in #452. Upstream's sources are byte for byte the same in
the two releases for both crates, only the manifests' versions moved, so each change carries over
as it was.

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

Also added, for a narrower row filter (`src/source.rs`, `src/opener/mod.rs`):
`ParquetSource::with_row_predicate` overrides only the predicate the row decoder evaluates, while
`predicate` still feeds row-group and page pruning. The opener rewrites and validates both, and
dictionary-column detection sees the row predicate. A DataFusion bump must carry this over or
drop it.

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

## parquet 59.3.3

Apache Arrow's `parquet` 59.3.3 from crates.io, patched through `[patch.crates-io]` in the workspace
manifest (same pattern as `datafusion-expr` below). `burrmill-parquet-source` is a separate vendored
crate; these edits apply to the `parquet` dependency shared by the engine, ingest, and bench.

- `src/column/reader/decoder.rs`: value and definition-level decode grows buffers without zero-filling
  spare capacity; definition-level skip reuses a scratch `Vec`.
- `src/arrow/record_reader/buffer.rs`: `pad_nulls` default-fills only null slots after the shuffle.
- `src/compression.rs`: Snappy decompress output avoids zero-filled `resize`.
- `src/file/serialized_reader.rs`: column page decompression reuses a scratch buffer across pages.
- `src/encodings/decoding.rs`: dictionary page decode avoids zero-filling unwritten dictionary tail
  slots (unread tail still default-filled).
- `src/arrow/array_reader/primitive_array.rs`: `INT32`/`INT64` physical columns targeted at
  `Decimal128` widen directly into the output array instead of an `Int64Array` plus `coerce_i64`.

Drop this copy when upstream absorbs the same changes, or re-apply them after an arrow-rs bump.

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
