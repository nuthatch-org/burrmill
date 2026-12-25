#!/usr/bin/env python3
"""ClickBench: best and median wall ms per query per engine over passes, ordered by absolute loss.

    python3 -I pairs.py CBT   # CBT/p<pass>/q<n>/clickbench-{time,duckdb}.jsonl
"""
import glob, json, re, statistics, sys

wall, cpu, loads, failed = {}, {}, [], []
for f in glob.glob(f"{sys.argv[1]}/p*/q*/clickbench-*.jsonl"):
    engine = "D" if f.endswith("duckdb.jsonl") else "B"
    for r in map(json.loads, open(f)):
        loads.append(r["load"])
        if r["code"]:
            failed.append((r["q"], engine, r["error"]))
            continue
        wall.setdefault((r["q"], engine), []).append(r["wall"] * 1000)
        cpu.setdefault((r["q"], engine), []).append(r["user"] + r["sys"])
passes = len(glob.glob(f"{sys.argv[1]}/p*"))
print(f"passes {passes}, load1 {min(loads):.1f} to {max(loads):.1f}, failed runs: {len(failed)}")
rows = []
for q in range(1, 44):
    b, d = wall[q, "B"], wall[q, "D"]
    rows.append((min(b) - min(d), q, min(b), min(d), statistics.median(b), statistics.median(d),
                 statistics.median(cpu[q, "B"]), statistics.median(cpu[q, "D"])))
tb, td = sum(r[2] for r in rows), sum(r[3] for r in rows)
print(f"sum of best: Burrmill {tb / 1000:.1f} s, DuckDB {td / 1000:.1f} s")
print("| Q | Burrmill best ms | DuckDB best ms | loss ms | ratio | Burrmill median ms | DuckDB median ms | Burrmill CPU s | DuckDB CPU s |")
print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
for loss, q, b, d, bm, dm, bc, dc in sorted(rows, reverse=True):
    print(f"| C{q} | {b:.0f} | {d:.0f} | {loss:.0f} | {b / d:.2f}x | {bm:.0f} | {dm:.0f} | {bc:.1f} | {dc:.1f} |")
