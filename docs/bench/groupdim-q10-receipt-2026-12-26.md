# group_dim Q10 receipt (2026-12-26, cloud VM)

Environment: debug build, `cargo test -p burrmill --features datafusion --test df_groupdim -- --test-threads=1`.

## Correctness (df_groupdim synthetic Q10 shape)

| Query | Rows (baseline = `BURRMILL_DISABLE_GROUP_DIM=1`) | Rows (with `group_dim`) | Match |
| --- | ---: | ---: | --- |
| `SUM(l_price)` Q10-shaped | 430 | 430 | bit-identical row strings |
| `MIN(l_price)` | 430 | 430 | bit-identical |
| `COUNT(l_price)` | 430 | 430 | bit-identical |

Edge cases on the **Q10-shaped join** (rewrite confirmed via `__group_dim` in EXPLAIN): duplicate `n_k` in `nat`, nullable `c_k` / `o_cust`, and `c_name <> 'Customer#000042'`. Answers match baseline (`BURRMILL_DISABLE_GROUP_DIM=1`).

SF10 TPC-H data and DuckDB 22/22 parity were **not** available on this VM; no SF10 timing numbers.

## Plan shape (regression guard)

With the rewrite enabled, EXPLAIN for the Q10-shaped `SUM` plan contains `__group_dim` and does **not** contain `Cross Join` (dimension equi-join is on `__group_dim_key`).

## Performance (local micro, not SF10)

Single-threaded `q10_shaped_sum_matches_baseline_and_rewrites` (release): about 0.2 to 0.4 s per run including engine setup and data generation; dominated by test fixture I/O, not useful as an SF10 benchmark. Treat as correctness-only on this host.

**ThinkPad SF10** DuckDB 22/22 parity and Q10 before/after bench vs `main` are out of scope for this VM; run on the reference host before merge.