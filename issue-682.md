# Regression from #682: 48 MB of `repeat` output is refused by a 64 MiB budget

**Affects:** unreleased `main` (d236e543), from d725a7a (#682). Not in v0.5.11.

## Repro

`rows.csv` is a header `id` and the integers 0 to 8192 (8,193 rows).

```sh
(echo id; seq 0 8192) > rows.csv
burrmill q "SELECT repeat(CAST(id AS VARCHAR),1500) FROM t" t=rows.csv --threads 1 --memory 67108864
```

| Build | 1 thread | 8 threads | Smallest budget that answers |
|---|---|---|---|
| v0.5.11 | ok | ok | not measured |
| 691f41b (parent of #682) | ok | ok | 53 / 53 MiB |
| d725a7a (#682) | refused | refused | not measured |
| with the fix | ok | ok | 53 / 52 MiB |

The answers that completed are byte-identical. The earlier job that found this also reports DuckDB 2.0.1 completing it; that was not re-run here.

## Cause

The budget charges a built value by the capacity of its buffers. DataFusion's string-view builder allocates blocks that double from 8 KiB to 2 MiB, and the last one is mostly empty. Before #682 a batch of 8,192 rows had one such tail. #682 evaluates a wide projection a slice at a time, and `concat_batches` over view arrays shares the slices' buffers rather than copying them, so every slice's tail stays allocated and charged until the answer is dropped. For example, a 512-row slice was charged 4,186,112 bytes.

## Fix

`Limits::keep` calls `shrink_to_fit` on a built array before charging it. Buffers shared with an input are not reallocated. The test is `a_sliced_answer_is_charged_for_its_bytes_not_its_builders_blocks` in `crates/burrmill/tests/df_host.rs`. The #682 wide-cell tests still pass.
