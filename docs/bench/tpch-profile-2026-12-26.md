# TPC-H shipping profile, 2026-12-26

## Measured setup

Base and benchmark source: `d725a7a03c41fe4316957140ad29eab55c42427f`.
Only documentation and shell entry points changed, so both revisions use the
same Rust source and Cargo profiles. Host `pepe-thinkpad`, Intel Core i9-13980HX,
Linux 6.12.94+deb13-amd64, rustc 1.95.0 (59807616e), tpchgen-cli 4.0.0.
The DuckDB CLI reported v2.0.1 (Cyanoptera) 8d78114e90 and its archive matched
the SHA-256 in the [December 14 commands](tpch-sf10-baseline-2026-12-14-commands.txt).

Those commands document a **release** build with a temporary timing driver
for the [December 14 SF10 results](tpch-sf10-baseline-2026-12-14.md).
That run used five warm samples and did not verify answers. No profile is
assumed for receipts without a recorded build. Comparing different revisions
and drivers cannot isolate the effect of the profile.

## Reproduction from the repository root

Use the verified CLI at `.tpch-session/duckdb`. The workspace's `cli` profile
inherits release, enables fat LTO, uses one codegen unit and strips symbols.

```sh
cargo build --locked --profile cli -p burrmill-bench
for sf in 1 10; do
  tpchgen-cli parquet -s "$sf" --parts=16 --output-dir=".tpch-session/sf$sf"
done
for threads in 8 1; do
  for sf in 1 10; do
    DIR=".tpch-session/sf$sf" THREADS="$threads" RUNS=1 \
      DUCKDB=.tpch-session/duckdb target/cli/burrmill-bench tpch
  done
done
```

The stock driver uses a 2 GiB Burrmill budget with temporary spill.
It compares floats with tolerance. A passing row cannot establish bitwise
equality for decimal averages. It reports the best warm time, so setting
`RUNS=10` would discard the samples needed for a median.
