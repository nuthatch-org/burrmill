#!/usr/bin/env python3
"""Top operators per query from explain-analyze.txt: elapsed_compute summed over partitions (CPU, not wall),
and for scans time_elapsed_processing / scanning_total. Prints markdown."""
import re, sys
def secs(s):
    m = re.fullmatch(r"([\d.]+)(ns|µs|ms|s)", s)
    return float(m[1]) * {"ns": 1e-9, "µs": 1e-6, "ms": 1e-3, "s": 1}[m[2]]
text = open(sys.argv[1]).read()
for qm in re.finditer(r"^Q(\d+) EXPLAIN ANALYZE\n(.*?)^Q\d+: operators spilled", text, re.M | re.S):
    q, body = qm[1], qm[2]
    ops = []
    for line in body.splitlines():
        m = re.match(r"\|\s*\|\s*(\s*)(\w+Exec): (.*)\|$", line) or re.match(r"\| Plan with Metrics \| (\s*)(\w+Exec): (.*)\|$", line)
        if not m: continue
        name, rest = m[2], m[3]
        ec = re.search(r"elapsed_compute=([\d.]+(?:ns|µs|ms|s))", rest)
        rows = re.search(r"output_rows=([\d.]+ ?[KMG]?)", rest)
        label = name
        if name == "DataSourceExec":
            p = re.search(r"projection=\[([^\]]*)\]", rest); label += " [" + (p[1] if p else "") + "]"
            pr = re.search(r"time_elapsed_processing=([\d.]+(?:ns|µs|ms|s))", rest)
            sc = re.search(r"time_elapsed_scanning_total=([\d.]+(?:ns|µs|ms|s))", rest)
            pp = re.search(r"pushdown_rows_pruned=([\d.]+ ?[KMG]?)", rest)
            ops.append((secs(pr[1]) if pr else 0, label + f" processing={pr[1] if pr else '-'} scanning_total={sc[1] if sc else '-'} pushdown_rows_pruned={pp[1] if pp else '-'}", rows[1] if rows else "-", "scan"))
            continue
        if name == "HashJoinExec":
            jt = re.search(r"join_type=(\w+)", rest)[1]
            bt = re.search(r"build_time=([\d.]+(?:ns|µs|ms|s))", rest); br = re.search(r"build_input_rows=([\d.]+ ?[KMG]?)", rest)
            label += f" {jt} build_time={bt[1] if bt else '-'} build_rows={br[1] if br else '-'}"
        if name == "AggregateExec":
            label += " " + re.search(r"mode=(\w+)", rest)[1]
        if ec: ops.append((secs(ec[1]), label, rows[1] if rows else "-", "cpu"))
    print(f"\n### Q{q}\n\n| operator | summed CPU or scan time s | output rows |\n|---|---:|---:|")
    for s, l, r, k in sorted(ops, reverse=True)[:6]:
        print(f"| {l} | {s:.2f} | {r} |")
