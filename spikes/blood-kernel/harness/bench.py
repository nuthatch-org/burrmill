#!/usr/bin/env python3
"""Head to head on TPC-H lineitem: Blood kernel, its Rust twin, DuckDB and burrmill.

usage: bench.py --sf 1 10 [--runs 10]   (writes receipts/bench-sf{N}.json and .txt)

Every timed run is a fresh process. Cold: the input file is dropped from the page cache first
(posix_fadvise). Warm: it was just read. Engines take turns, so load falls on all alike.
"""
import argparse, glob, hashlib, json, os, platform, statistics, subprocess, tempfile, time
from common import *
from differential import headline

DATA = os.environ.get("BK_DATA", os.path.expanduser("~/.cache/bkspike-data"))
TPCH = os.environ.get("TPCH", os.path.expanduser("~/burrmill-orchestra/data/tpch"))
COLUMNS = {"q6": ["l_shipdate", "l_discount", "l_quantity", "l_extendedprice"], "q1": LINEITEM}
THREADS = 8


def prepare(sf):
    """Converts once, outside every timed run."""
    src = f"{TPCH}/sf{sf}/lineitem"
    out = f"{DATA}/sf{sf}"
    os.makedirs(out, exist_ok=True)
    took = {}
    for q, cols in COLUMNS.items():
        bkc = f"{out}/{q}.bkc"
        if not os.path.exists(bkc):
            start = time.time()
            convert(src, bkc, cols, CHAR1 if q == "q1" else "-")
            took[bkc] = round(time.time() - start, 1)
    db = f"{out}/lineitem.duckdb"
    if not os.path.exists(db):
        start = time.time()
        r = run([DUCKDB, "-no-agent", db, "-c",
                 f"create table lineitem as select {','.join(LINEITEM)} from read_parquet('{src}/*.parquet')"])
        assert r.returncode == 0, r.stderr
        took[db] = round(time.time() - start, 1)
    return src, out, db, took


def engines(q, src, out, db):
    """name -> (threads, command, input files, parser of stdout)."""
    duck = [DUCKDB, "-no-agent", "-csv", "-nullvalue", "\\N"]
    parquet = sorted(glob.glob(f"{src}/*.parquet"))
    pq = f"read_parquet('{src}/*.parquet')"

    def kern(o):
        return canonical(o, KINDS[q], "kernel")

    def dk(o):
        return canonical(o, KINDS[q], "duckdb")

    def bm(o):
        if q == "q1":
            lines = o.strip().split("\n")
            o = "\n".join([lines[0]] + [",".join([x.encode().hex().upper() for x in l.split(",")[:2]]
                                                 + l.split(",")[2:]) for l in lines[1:]])
        return canonical(o, KINDS[q], "duckdb")

    e = {
        "blood kernel": (1, [BLOOD_KERNEL, q, f"{out}/{q}.bkc", "--timing"], [f"{out}/{q}.bkc"], kern),
        "rust twin": (1, [os.path.join(BUILD, "rust-kernel"), q, f"{out}/{q}.bkc", "--timing"],
                      [f"{out}/{q}.bkc"], kern),
    }
    for n in (1, THREADS):
        e[f"duckdb parquet t{n}"] = (n, duck + ["-c", f"set threads={n}; {sql(q, pq)}"], parquet, dk)
        e[f"duckdb native t{n}"] = (n, duck + [db, "-readonly", "-c", f"set threads={n}; {sql(q, 'lineitem')}"],
                                    [db], dk)
        e[f"burrmill parquet t{n}"] = (n, [BURRMILL, "q", sql(q, "lineitem", "burrmill"), f"lineitem={src}",
                                           "--threads", str(n), "--format", "csv"], parquet, bm)
    return e


def evict(files):
    for f in files:
        fd = os.open(f, os.O_RDONLY)
        os.fsync(fd)
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        os.close(fd)


def timed(cmd):
    """Wall seconds, peak RSS in KiB (wait4's ru_maxrss), stdout, stderr."""
    with tempfile.TemporaryFile("w+") as out, tempfile.TemporaryFile("w+") as err:
        start = time.perf_counter()
        p = subprocess.Popen(cmd, stdout=out, stderr=err)
        _, status, usage = os.wait4(p.pid, 0)
        wall = time.perf_counter() - start
        p.returncode = os.waitstatus_to_exitcode(status)
        out.seek(0)
        err.seek(0)
        stdout, stderr = out.read(), err.read()
        if p.returncode != 0:
            raise RuntimeError(f"{cmd[0]} exit {p.returncode}: {stderr[:400]}")
        return wall, usage.ru_maxrss, stdout, stderr


def fields(err):
    return {k: int(v) for k, v in (w.split("=") for w in err.split() if "=" in w) if v.isdigit()}


def stats(xs):
    return {"median": statistics.median(xs), "min": min(xs), "max": max(xs), "runs": xs}


def in_memory_duckdb(q, src, runs):
    """DuckDB's query time alone, on a table already in memory, one thread."""
    script = ["set threads=1;",
              f"create table lineitem as select {','.join(COLUMNS[q])} from read_parquet('{src}/*.parquet');",
              sql(q, "lineitem") + ";", ".timer on"] + [sql(q, "lineitem") + ";"] * runs
    r = run([DUCKDB, "-no-agent", "-csv"], input="\n".join(script) + "\n", timeout=1800)
    ms = [float(l.split()[4]) * 1000 for l in r.stdout.splitlines() if l.startswith("Run Time")]
    assert len(ms) == runs, r.stdout[-500:] + r.stderr[-500:]
    return stats(ms)


def version(cmd):
    return run(cmd).stdout.strip().split("\n")[0]


def host():
    cpu = next(l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name"))
    os_name = next(l.split("=", 1)[1].strip().strip('"') for l in open("/etc/os-release")
                   if l.startswith("PRETTY_NAME"))
    return {
        "cpu": cpu, "logical_cpus": os.cpu_count(), "cpus_usable": len(os.sched_getaffinity(0)),
        "os": f"{os_name}, {platform.release()}",
        "rustc": version(["rustc", "--version"]),
        "blood": version([os.path.expanduser("~/.blood/bin/blood"), "--version"]),
        "duckdb": version([DUCKDB, "-no-agent", "--version"]),
        "burrmill_commit": version(["git", "-C", HERE, "rev-parse", "origin/main"]),
    }


def bench(sf, runs, parity):
    src, out, db, converted = prepare(sf)
    res = {"sf": sf, "runs": runs, "host": host(), "rss_floor_mib": timed(["true"])[1] / 1024, "load_before": os.getloadavg(), "converted_s": converted,
           "parity": parity, "queries": {}}
    for q in ("q6", "q1"):
        e = engines(q, src, out, db)
        ref = e["duckdb parquet t1"][3](timed(e["duckdb parquet t1"][1])[2])
        rec = {n: {"threads": t, "cold": [], "warm": [], "rss_kib": [], "differs": 0, "timing": []}
               for n, (t, *_) in e.items()}
        for mode in ("cold", "warm"):
            if mode == "warm":
                for name in e:
                    timed(e[name][1])
            for i in range(runs):
                names = list(e)
                for name in names[i % len(names):] + names[:i % len(names)]:
                    _, cmd, files, parse = e[name]
                    if mode == "cold":
                        evict(files)
                    wall, rss, stdout, stderr = timed(cmd)
                    r = rec[name]
                    r[mode].append(wall * 1000)
                    r["rss_kib"].append(rss)
                    got = parse(stdout)
                    if got != ref:
                        r["differs"] = max(r["differs"], sum(
                            a != b for x, y in zip(got, ref) for a, b in zip(x.split(","), y.split(",")))
                            or abs(len(got) - len(ref)))
                    if mode == "warm" and "kernel_ns" in stderr:
                        r["timing"].append(fields(stderr))
        for name, r in rec.items():
            r["cold_ms"], r["warm_ms"] = stats(r.pop("cold")), stats(r.pop("warm"))
            r["peak_rss_mib"] = max(r.pop("rss_kib")) / 1024
            t = r.pop("timing")
            if t:
                r["kernel_ms"] = stats([x["kernel_ns"] / 1e6 for x in t])
                r["load_ms"] = stats([x["load_ns"] / 1e6 for x in t])
                r["kernel_allocs"] = t[0]["kernel_allocs"]
                r["total_allocs"] = t[0]["total_allocs"]
                r["kernel_alloc_bytes"] = t[0]["kernel_alloc_bytes"]
        res["queries"][q] = {"reference_rows": ref, "sha256": hashlib.sha256("\n".join(ref).encode()).hexdigest(),
                             "engines": rec, "duckdb_in_memory_ms": in_memory_duckdb(q, src, runs)}
    res["load_after"] = os.getloadavg()
    return res


def report(res):
    out = ["Correctness first.", headline(res["parity"]["totals"]), ""]
    h = res["host"]
    out.append(f"TPC-H SF{res['sf']} lineitem, {res['runs']} runs each, {h['cpu']}, {h['cpus_usable']} CPUs, "
               f"load {res['load_before'][0]:.1f} before, {res['load_after'][0]:.1f} after")
    out.append(f"RSS below {res['rss_floor_mib']:.0f} MiB is the harness's own floor.")
    for q, r in res["queries"].items():
        out.append(f"\n{q.upper()}  answer sha256 {r['sha256'][:16]} ({len(r['reference_rows'])} rows)")
        out.append(f"{'engine':22} {'thr':>3} {'cold ms med (min-max)':>25} {'warm ms med (min-max)':>25} "
                   f"{'RSS MiB':>8}  exact vs DuckDB")
        for name, e in r["engines"].items():
            def f(s):
                return f"{s['median']:.0f} ({s['min']:.0f}-{s['max']:.0f})"
            exact = "yes" if not e["differs"] else f"NO, {e['differs']} values differ"
            out.append(f"{name:22} {e['threads']:>3} {f(e['cold_ms']):>25} {f(e['warm_ms']):>25} "
                       f"{e['peak_rss_mib']:>8.0f}  {exact}")
        out.append("kernel only, data already in memory, 1 thread (median ms, min-max):")
        for name in ("blood kernel", "rust twin"):
            e = r["engines"][name]
            k = e["kernel_ms"]
            out.append(f"  {name:20} {k['median']:.1f} ({k['min']:.1f}-{k['max']:.1f})  "
                       f"allocations in kernel {e['kernel_allocs']}, {e['kernel_alloc_bytes']} bytes; "
                       f"load+verify {e['load_ms']['median']:.0f}")
        k = r["duckdb_in_memory_ms"]
        out.append(f"  {'duckdb table':20} {k['median']:.1f} ({k['min']:.1f}-{k['max']:.1f})  "
                   "allocations not measured")
        out.append(f"  {'burrmill':20} not measured")
    return "\n".join(out) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sf", type=int, nargs="+", default=[1])
    ap.add_argument("--runs", type=int, default=10)
    a = ap.parse_args()
    parity = json.load(open(os.path.join(HERE, "receipts", "parity.json")))
    for sf in a.sf:
        res = bench(sf, a.runs, parity)
        with open(os.path.join(HERE, "receipts", f"bench-sf{sf}.json"), "w") as f:
            json.dump(res, f, indent=1)
        text = report(res)
        with open(os.path.join(HERE, "receipts", f"bench-sf{sf}.txt"), "w") as f:
            f.write(text)
        print(text, flush=True)


if __name__ == "__main__":
    main()
