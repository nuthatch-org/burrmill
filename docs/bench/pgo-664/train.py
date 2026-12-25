"""The PGO training run: train.py INSTRUMENTED_BINARY. Every TPC-H and #661 gated query, once."""
import os, sys
import measure

if "LLVM_PROFILE_FILE" in os.environ:
    measure.ENV["LLVM_PROFILE_FILE"] = os.environ["LLVM_PROFILE_FILE"]
for name in ("tpch", "gate"):
    tables, queries = measure.suite(name)
    for _, sql in queries:
        measure.cold(measure.argv(sys.argv[1], tables, sql))
    print("trained", name, len(queries))
