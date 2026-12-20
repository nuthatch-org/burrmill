#!/usr/bin/env python3
"""Best of N passes per query from passes/pass*.txt (one run per engine per pass)."""
import glob, re, sys
d = sys.argv[1]
duck, burr, pool, loads = {}, {}, {}, []
for f in sorted(glob.glob(d + "/passes/pass*.txt")):
    t = open(f).read()
    loads.append((re.search(r"before: ([\d.]+)", t).group(1), re.search(r"after: ([\d.]+)", t).group(1)))
    for m in re.finditer(r"^\| (\d+) \| (\d+) \| \d+ \| (\d+) \| \d+ \|[^|]*\|[^|]*\|[^|]*\| ([a-z ]+) \|", t, re.M):
        q = int(m[1]); duck.setdefault(q, []).append(int(m[2])); burr.setdefault(q, []).append(int(m[3]))
    for m in re.finditer(r"^Q(\d+): Burrmill's pool held at most (\d+) MiB", t, re.M):
        pool[int(m[1])] = max(pool.get(int(m[1]), 0), int(m[2]))
print("passes:", len(loads), "load1 before->after:", ", ".join(f"{a}->{b}" for a, b in loads))
print("| Q | DuckDB best ms | Burrmill best ms | ratio | Burrmill median ms | DuckDB median ms | pool peak MiB | Burrmill min-max ms | DuckDB min-max ms | pairs Burrmill faster |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
med = lambda v: sorted(v)[len(v) // 2]
rows = []
for q in sorted(duck):
    db, bb = min(duck[q]), min(burr[q])
    wins = sum(b < x for b, x in zip(burr[q], duck[q]))
    rows.append((bb / db, q, db, bb, med(burr[q]), med(duck[q]), pool.get(q, 0), wins, len(burr[q]), f'{min(burr[q])}-{max(burr[q])}', f'{min(duck[q])}-{max(duck[q])}'))
for r in sorted(rows, key=lambda r: r[1]):
    print(f"| {r[1]} | {r[2]} | {r[3]} | {r[0]:.2f}x | {r[4]} | {r[5]} | {r[6]} | {r[9]} | {r[10]} | {r[7]} of {r[8]} |")
print("\nworst by best-of ratio:", [r[1] for r in sorted(rows, reverse=True)[:8]])
