"""Cold/warm wall, CPU and peak RSS of burrmill CLI builds beside the DuckDB CLI (#664).

usage: measure.py OUT.json SUITES RUNS NAME=BINARY...   (SUITES: tpch,gate,hits; NAME duckdb=duckdb)
Env: WORK, SF1 (TPC-H SF1, <table>/*.parquet), DUCKDB (the pinned CLI). $WORK holds gate/ (data/ and
q/*.sql of the #661 gate) and hits/ (hits.parquet, a 1,000,000-row ClickBench slice, and queries.sql).
Cold: a fresh process. Warm: repeats in one shell session after a first. Order rotates per run.
"""
import json, os, re, subprocess, sys, tempfile, time
from pathlib import Path

W = Path(__file__).resolve().parents[3]
R = Path(os.environ.get("WORK", "/tmp/pgo-664"))
SF1 = Path(os.environ.get("SF1", R / "sf1"))
DUCK = os.environ.get("DUCKDB", "duckdb")
ENV = {"TZ": "UTC", "LANG": "C", "HOME": str(R), "PATH": "/usr/bin:/bin"}


def suite(name):
    """(tables {name: path}, queries [(id, sql)])"""
    if name == "tpch":
        t = {p.name: str(p) for p in sorted(SF1.iterdir()) if p.is_dir()}
        d = W / "crates/burrmill-bench/tpch"
        q = [(f"q{n}", (d / f"q{n}.sql").read_text()) for n in range(1, 23)]
    elif name == "gate":
        d = R / "gate"
        t = {"events": str(d / "data/events"), "accounts": str(d / "data/accounts.parquet")}
        q = [(p.stem, p.read_text()) for p in sorted((d / "q").glob("*.sql"))]
    else:
        t = {"hits": str(R / "hits/hits.parquet")}
        lines = (R / "hits/queries.sql").read_text().splitlines()
        q = [(f"c{i}", s) for i, s in enumerate(lines)]
    clean = []
    for i, s in q:
        s = " ".join(l for l in s.splitlines() if not l.strip().startswith("--"))
        clean.append((i, s.strip().rstrip(";")))
    return t, clean


def views(tables):
    out = []
    for n, p in tables.items():
        g = p + "/*.parquet" if os.path.isdir(p) else p
        out.append(f"CREATE VIEW {n} AS SELECT * FROM read_parquet('{g}', binary_as_string=true);")
    return "\n".join(out)


def argv(binary, tables, sql, threads=8):
    named = [f"{n}={p}" for n, p in tables.items()]
    if binary == "duckdb":
        return [DUCK, "-no-agent", "-csv", "-c", f"SET threads={threads};", "-c", views(tables), "-c", sql]
    return [binary, "q", sql, *named, "--threads", str(threads)]


def cold(cmd):
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        at = time.perf_counter()
        pid = os.posix_spawn(cmd[0], cmd, ENV, file_actions=[
            (os.POSIX_SPAWN_DUP2, out.fileno(), 1), (os.POSIX_SPAWN_DUP2, err.fileno(), 2)])
        _, status, u = os.wait4(pid, 0)
        wall = (time.perf_counter() - at) * 1000
        out.seek(0), err.seek(0)
        if status:
            raise RuntimeError(err.read().decode(errors="replace")[:300])
        return wall, (u.ru_utime + u.ru_stime) * 1000, u.ru_maxrss, out.read().decode(errors="replace")


def warm(binary, tables, sql, repeats):
    """Seconds the shell's own timer gives each repeat after the first, in ms."""
    if binary == "duckdb":
        cmd = [DUCK, "-no-agent", "-csv"]
        head = "SET threads=8;\n" + views(tables) + "\n.output /dev/null\n.timer on\n"
    else:
        cmd = [binary, *[f"{n}={p}" for n, p in tables.items()], "--threads", "8"]
        head = ".timer on\n"
    script = head + (sql + ";\n") * (repeats + 1)
    p = subprocess.run(cmd, input=script, capture_output=True, text=True, env=ENV, timeout=600)
    text = p.stdout + p.stderr
    if binary == "duckdb":
        t = [float(x) * 1000 for x in re.findall(r"Run Time \(s\): real ([0-9.]+)", text)]
    else:
        units = {"s": 1000, "ms": 1, "µs": 0.001, "us": 0.001}
        t = [float(x) * units[u] for x, u in re.findall(r"(?:Time|time|Run Time)[^0-9]*([0-9.]+) ?(ms|µs|us|s)\b", p.stderr)]
    if len(t) != repeats + 1:
        raise RuntimeError(f"{len(t)} timings: {text[-300:]!r}")
    return t[1:]


def main():
    out, suites, runs = sys.argv[1], sys.argv[2].split(","), int(sys.argv[3])
    bins = dict(a.split("=", 1) for a in sys.argv[4:])
    result = {"load_start": os.getloadavg(), "queries": {}}
    for sname in suites:
        tables, queries = suite(sname)
        for qid, sql in queries:
            key = f"{sname}/{qid}"
            row = {n: {"cold": [], "cpu": [], "rss": [], "warm": [], "out": None, "error": None} for n in bins}
            names = list(bins)
            for n in names:  # one untimed run: page cache, answer, refusals
                try:
                    row[n]["out"] = cold(argv(bins[n], tables, sql))[3]
                except Exception as e:
                    row[n]["error"] = str(e)
            ok = [n for n in names if not row[n]["error"]]
            for i in range(runs):
                k = i % max(len(ok), 1)
                for n in ok[k:] + ok[:k]:
                    w, c, rss, text = cold(argv(bins[n], tables, sql))
                    row[n]["cold"].append(w), row[n]["cpu"].append(c), row[n]["rss"].append(rss)
            for n in ok:
                try:
                    row[n]["warm"] = warm(bins[n], tables, sql, runs)
                except Exception as e:
                    row[n]["warm_error"] = str(e)
            result["queries"][key] = row
            Path(out).write_text(json.dumps(result))
            print(key, {n: (round(sorted(v["cold"])[len(v["cold"]) // 2]) if v["cold"] else "ERR") for n, v in row.items()}, flush=True)
    result["load_end"] = os.getloadavg()
    Path(out).write_text(json.dumps(result))


if __name__ == "__main__":
    main()
