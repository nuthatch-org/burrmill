#!/usr/bin/env python3
"""Process CPU seconds (user+sys) of one `burrmill-bench tpch` run of query argv[1], argv[2] repeats."""
import os, resource, subprocess, sys
env = dict(os.environ, DIR=os.path.expanduser("~/burrmill-orchestra/data/tpch/sf10"), THREADS="8",
           RUNS=sys.argv[2], BUDGET="2147483648", QUERIES=sys.argv[1], ENGINE="burrmill")
b = os.environ.get("BENCH", "/home/grokbot/orchestra/cargo-target/burrmill/release/burrmill-bench")
subprocess.run([b, "tpch"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
r = resource.getrusage(resource.RUSAGE_CHILDREN)
print(f"{r.ru_utime + r.ru_stime:.2f}")
