#!/usr/bin/env python3
"""Top 3 self-time symbols of each query, from the samples run.py wrote.

    python3 -I perquery.py OUTDIR

Symbol naming is report.py's (profile-665/, #675); run this from the directory that holds it.
"""
import collections
import glob
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import report

cache, per_query = {}, {}
for f in glob.glob(f"{sys.argv[1]}/*.samples"):
    suite, q = re.search(r"(tpch|clickbench)-q(\d+)\.", f).groups()
    per_query[suite, int(q)] = report.resolve(f, cache)
wanted = collections.defaultdict(set)
for located in per_query.values():
    for path, address in located:
        wanted[path].add(address)
for path, addresses in wanted.items():
    name = os.path.basename(path)
    if name == "libc.so.6":
        cache[path][1].update(report.libc_names(path, addresses))
    elif name == "burrmill":
        cache[path][1].update(report.addr2line(path, sorted(addresses)))
for (suite, q), located in sorted(per_query.items()):
    functions = collections.Counter()
    for (path, address), weight in located.items():
        here = f"[{os.path.basename(path)}]"
        functions[cache.get(path, (None, {}))[1].get(address, (here,))[0]] += weight
    total = sum(functions.values())
    top = "; ".join(f"{100 * n / total:.1f}% {f}" for f, n in functions.most_common(3))
    print(f"{'H' if suite == 'tpch' else 'C'}{q}\t{total / 100:.2f}\t{top}")
