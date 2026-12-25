"""Aggregates measure.py JSON: report.py BASE OUT.json...  (geomeans over queries all builds ran)."""
import csv, io, json, math, statistics as st, sys


def rows(text):
    return sorted(list(csv.reader(io.StringIO(text)))[1:])


def same(a, b, tol=1e-9):
    a, b = rows(a), rows(b)
    if len(a) != len(b):
        return False
    for x, y in zip(a, b):
        if len(x) != len(y):
            return False
        for u, v in zip(x, y):
            if u != v:
                try:
                    if not math.isclose(float(u), float(v), rel_tol=tol, abs_tol=tol):
                        return False
                except ValueError:
                    return False
    return True


def trimmed(xs):
    q = st.quantiles(xs, n=4, method="inclusive")
    lo, hi = q[0] - 1.5 * (q[2] - q[0]), q[2] + 1.5 * (q[2] - q[0])
    kept = [x for x in xs if lo <= x <= hi]
    return st.median(kept), len(xs) - len(kept)


def geo(xs):
    return math.exp(sum(map(math.log, xs)) / len(xs))


base = sys.argv[1]
for path in sys.argv[2:]:
    d = json.load(open(path))
    qs = d["queries"]
    print(f"\n== {path}: load {d['load_start'][0]:.0f} -> {d.get('load_end', [0])[0]:.0f}")
    suites = sorted({k.split("/")[0] for k in qs})
    for s in suites:
        all_q = {k: v for k, v in qs.items() if k.startswith(s + "/")}
        names = list(next(iter(all_q.values())))
        common = {k: v for k, v in all_q.items() if all(v[n]["cold"] and v[n]["warm"] for n in names)}
        print(f"-- {s}: {len(common)}/{len(all_q)} queries run by every build")
        for k, v in all_q.items():
            if k not in common:
                print("   skipped", k, {n: (v[n]["error"] or v[n].get("warm_error", ""))[:90] for n in names if v[n]["error"] or v[n].get("warm_error")})
        if not common:
            continue
        print("| build | cold | cold w/o outliers (N) | warm | warm w/o outliers (N) | CPU | peak RSS | cold vs DuckDB | answers = base | = DuckDB |")
        for n in names:
            out = [n]
            for metric in ("cold", "warm"):
                ratio = lambda f: geo([max(f(v[n][metric]), 0.5) / max(f(v[base][metric]), 0.5) for v in common.values()])
                out.append(f"{ratio(st.median):.3f}")
                out.append(f"{ratio(lambda x: trimmed(x)[0]):.3f} ({sum(trimmed(v[n][metric])[1] for v in common.values())})")
            for metric in ("cpu", "rss"):
                out.append(f"{geo([st.median(v[n][metric]) / st.median(v[base][metric]) for v in common.values()]):.3f}")
            if "duckdb" in names:
                out.append(f"{geo([st.median(v[n]['cold']) / st.median(v['duckdb']['cold']) for v in common.values()]):.3f}")
                duck = [k for k, v in common.items() if not same(v[n]["out"], v["duckdb"]["out"])]
            bad = [k for k, v in common.items() if not same(v[n]["out"], v[base]["out"])]
            out.append(f"{len(common) - len(bad)}/{len(common)}" + (f" not: {bad}" if bad else ""))
            if "duckdb" in names:
                out.append(f"{len(common) - len(duck)}/{len(common)}" + (f" not: {duck}" if duck else ""))
            print("| " + " | ".join(out) + " |")
        print("   sum of cold medians ms:", {n: round(sum(st.median(v[n]["cold"]) for v in common.values())) for n in names})
        print("   median peak RSS MiB:", {n: round(st.median([st.median(v[n]["rss"]) for v in common.values()]) / 1024) for n in names})
        print("   worst cold ratio to base:", {n: round(max(st.median(v[n]["cold"]) / st.median(v[base]["cold"]) for v in common.values()), 2) for n in names})
