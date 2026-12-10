# Q1 and Q6 at SF10: flamegraphs, and why no decode fix is in this PR

Docs only. **No code change and no speedup is claimed.**

## What is here

- `scan-profile-q1-sf10-2026-12-08.svg`, `scan-profile-q6-sf10-2026-12-08.svg`: flamegraphs of the gdb
  samples taken in the earlier session (main 179bb7d plus an unmerged shrink change, branch
  `agent/q-20261208-172002-4a0`, 8 threads, 2 GiB budget, SF10 from `tpchgen-cli --parts 16`). They are
  ~175 (Q6) and ~219 (Q1) busy-thread samples of 12 frames, so shares are coarse (measured: sampling).
  Rendered from the `.folded` files by `folded2svg.py`, because `inferno` is not installable offline here.
  `kernel.perf_event_paranoid` is 3 and there is no sudo, so `perf` is out; `gdb-sample.sh` and
  `gdb-fold.py` are the sampler.
- I could not re-profile on current main: the release `burrmill-bench` build did not finish in the
  session (host load 15 to 86, `datafusion` still compiling after ~80 min). So these are the earlier
  samples, not new ones.

## Biggest decode items in those samples (measured: sampling)

| Leaf | Q6 | Q1 |
|---|---:|---:|
| `snap::decompress::Decoder::decompress` | 37 of 175 (21%) | 11 of 219 (5%) |
| `RleDecoder::get_batch_with_dict` | 28 (16%) | 13 (6%) |

## Why no fix yet (inferred, not tried)

- Both live in the `parquet` 59.3.3 crate, which is not vendored; changing them means vendoring it.
- `get_batch_with_dict` in 59.3.3 is already chunked, bounds-checked once per 16 and vectorisable.
- SF10 pages barely compress: for `lineitem.10.parquet` row group 0, `l_quantity` is 86,172 bytes
  compressed of 86,306, `l_discount` 57,479 of 57,485, `l_shipdate` 181,541 of 181,499 (DuckDB
  `parquet_metadata`, measured). Snappy is spending its time on near-literal blocks, so the cheap lever
  is not to decompress them twice or to skip the codec, neither of which the reader's API offers.
  A faster snappy path would need a codec swap in vendored `parquet`.
- Q1's biggest single item is not decode: `checked::Groups::update_batch` (40 of 219) plus group-key
  hashing. The earlier note's candidates (dictionary group keys, fused Q6 compares) stand.

## To finish

Build `burrmill-bench` on a quiet host, run `docs/bench/gdb-sample.sh` for Q1 and Q6 with ~80 samples,
re-render, then alternate before/after with `QUERIES=1,6 RUNS=7` and state the load.
