# Q6 and Q1 at SF10 on current main: where the `lineitem` decode goes, and why no fix is in this PR

Docs only. **No code change and no speedup is claimed.** This repeats the 9 December samples
(`scan-profile-decode-2026-12-09.md`) on current main, which they could not do, and splits the
decode by what does it.

## Setup (measured)

- main `f702fd8`, `cargo build --locked --release -p burrmill-bench`, SF10 from `tpchgen-cli --parts 16`
  (16 `lineitem` files, 33 row groups of about 113,600 rows each, every column dictionary-encoded and
  Snappy-compressed, decimals stored as INT64).
- Sampler: `docs/bench/gdb-sample.sh`'s loop (gdb `thread apply all bt 14`, parked threads dropped by
  `gdb-fold.py`), 8 threads, 2 GiB budget, Burrmill alone. Q6: 50 dumps, 350 busy-thread stacks. Q1:
  40 dumps, 286 stacks. `perf` is still unavailable (`perf_event_paranoid` 3). Shares are coarse.
- Folded stacks: `scan-profile-q6-sf10-2026-12-11.folded`, `scan-profile-q1-sf10-2026-12-11.folded`.

## Where the samples are (measured: sampling)

A stack counts toward every row whose frame it contains, so rows overlap.

| What | Frame matched | Q6 | Q1 |
|---|---|---:|---:|
| All column decode | `GenericRecordReader::read_records` | 203 of 350 (58%) | 88 of 286 (31%) |
| Dictionary index unpack and gather | `RleDecoder::get_batch_with_dict` | 87 (25%) | 36 (13%) |
| Snappy | `snap::decompress::Decoder::decompress` | 74 (21%) | 20 (7%) |
| INT64 to Decimal128 widening | `primitive_array::coerce_i64` (`PrimitiveArray::unary`) | 35 (10%) | 10 (3%) |
| Dictionary page load | `DictDecoder::set_dict` | 16 (5%) | 2 (1%) |
| Zeroing the page buffer before Snappy writes it | `memset` under `SnappyCodec::decompress` | 12 (3%) | 3 (1%) |
| Filter above the scan | `arrow_select::filter::filter_record_batch` | 42 (12%) | 26 (9%) |
| Q1's grouped sums | `checked::Groups::update_batch` | 1 | 50 (17%) |

Q6's top three are unchanged from 9 December: the dictionary gather, then Snappy. The widening was
not named then: `parquet` reads an INT64 decimal into an `Int64Array` and then allocates and fills a
second, 16-byte-wide buffer for the `Decimal128` the schema asks for (`coerce_i64`, parquet 59.3.3
`src/arrow/array_reader/primitive_array.rs` line 331), one pass per batch per decimal column.

## Checked and ruled out (measured)

- Page faults from freed buffers handed back to the OS: about 14,000 minor faults for a whole
  `QUERIES=1,6 RUNS=5` run. Turning jemalloc's decay off (`_RJEM_MALLOC_CONF=dirty_decay_ms:-1,muzzy_decay_ms:-1`)
  cut that to about 12,000 and moved nothing else past noise: user CPU 29.79 / 29.41 s without, 29.16 /
  30.23 s with. Q1 566 / 569 ms without, 540 / 572 ms with. Q6 204 / 211 ms without, 205 / 222 ms with.
  (Best of 5, run in alternation, load1 7 to 12, so noisy.)
- The filter above the scan already projects: `ProgressiveFilterExec` outputs the two columns the sum
  reads (36.0 MB for 1.14 M rows), not all four.

## Why no fix (inferred from the code, not tried)

Every decode row above is inside the `parquet` 59.3.3 crate, which is not vendored. `burrmill-parquet-source`
hands it a schema and a row selection and gets Arrow arrays back. Its API has no hook for the codec,
the dictionary gather, or the decimal width. Each fix needs a `[patch.crates-io]` copy of `parquet`.
That changes `Cargo.lock` and means carrying a fork of a large crate, so it needs a decision before
anyone writes code. The three candidates, cheapest first:

1. Zeroing: `SnappyCodec::decompress` calls `resize(len, 0)` before Snappy overwrites every byte. That
   is 3% of Q6, and writing into spare capacity would remove it.
2. Widening, 10% of Q6: when a column chunk is dictionary-encoded and the target is `Decimal128`, widen
   the dictionary once (at most a few thousand values) and gather 16-byte values from it. That drops the
   per-batch second pass and its allocation. The gather writes twice the bytes, so the saving is less
   than 10%.
3. Snappy, 21% of Q6: the pages barely compress (9 December's `parquet_metadata` figures), but they are
   still Snappy-framed and have to be decoded. `snap` 1.1.2 is the latest release, so this needs a
   different codec implementation, not a version bump.

Before any of these, alternate builds with `QUERIES=1,6 RUNS=7` on a host with load under 2, because
3% to 10% of the scan's CPU is inside the noise of these runs.

## Timings on this build (measured, for reference)

```
DIR=~/burrmill-orchestra/data/tpch/sf10 ENGINE=burrmill QUERIES=1,6,12,14 RUNS=5 THREADS=8 burrmill-bench tpch   # load1 20
DIR=~/burrmill-orchestra/data/tpch/sf1  ENGINE=burrmill QUERIES=1,6       RUNS=5 THREADS=8 burrmill-bench tpch   # load1 7
```

| Q | SF10 ms (best of 5) | SF1 ms (best of 5) |
|---|---:|---:|
| 1 | 687 | 67 |
| 6 | 251 | 25 |
| 12 | 278 | |
| 14 | 333 | |
