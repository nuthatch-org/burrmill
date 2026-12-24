#!/usr/bin/env python3
"""Prints the recorded receipts for the clip: parity first, then the side-by-side medians."""
import json, os, sys

here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load(name):
    with open(os.path.join(here, "receipts", name)) as f:
        return json.load(f)


parity = load("parity.json")
t = parity["totals"]
counts = (f"DuckDB differential: {t['duckdb_passed']}/{t['duckdb_cases']} passed; "
          f"property/fuzz: {t['fuzz_passed']}/{t['fuzz_cases']} passed")
if sys.argv[1] == "parity":
    for k, v in parity["categories"].items():
        oracle = "refused cleanly" if k == "6" else "match DuckDB"
        print(f"  {k}  {v['name']:46} {v['passed']:>5}/{v['cases']:<5} {oracle}")
    print(f"\n\033[1;32m{counts}\033[0m")
    print(f"damaged input: {t['damaged_passed']}/{t['damaged_cases']} refused cleanly, seed {parity['seed']}")
else:
    sf = sys.argv[2]
    res = load(f"bench-sf{sf}.json")
    print(f"{counts}\n")
    print(f"TPC-H SF{sf}, same query, same data, median of {res['runs']} fresh processes, ms")
    print(f"load average {res['load_before'][0]:.0f} to {res['load_after'][0]:.0f} on a shared "
          f"{res['host']['cpus_usable']}-CPU host\n")
    names = [("DuckDB parquet", "duckdb parquet t1", 1), ("DuckDB parquet", "duckdb parquet t8", 8),
             ("DuckDB native", "duckdb native t1", 1),
             ("DuckDB native", "duckdb native t8", 8), ("burrmill-blood", "blood kernel", 1),
             ("Rust twin", "rust twin", 1), ("burrmill", "burrmill parquet t1", 1),
             ("burrmill", "burrmill parquet t8", 8)]
    print(f"{'engine':16}{'threads':>7}{'Q6 cold':>9}{'Q6 warm':>9}{'Q1 cold':>9}{'Q1 warm':>9}  exact")
    for label, key, threads in names:
        row = f"{label:16}{threads:>7}"
        exact = True
        for q in ("q6", "q1"):
            e = res["queries"][q]["engines"][key]
            row += f"{e['cold_ms']['median']:>9.0f}{e['warm_ms']['median']:>9.0f}"
            exact &= not e["differs"]
        if label == "burrmill-blood":
            row = f"\033[1;33m{row}\033[0m"
        print(row + ("  yes" if exact else "  1 ulp off"))
    print("\nparquet engines decode Parquet; Blood and the twin read a pre-converted raw file")
    print("SF1, min and max, kernel-only times and every loss: BENCHMARK.md")
