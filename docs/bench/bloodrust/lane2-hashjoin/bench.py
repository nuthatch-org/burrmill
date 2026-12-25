#!/usr/bin/env python3
"""TPC-H join queries over Parquet, a fresh process per run, decode included.

bench.py --data DIR --duckdb BIN --burrmill LABEL=BIN [--burrmill ...] [--blood BIN] --out FILE.json

Queries: q1 q3 q5 q6 q9 q18. Cold evicts the input files with msync(MS_INVALIDATE) and checks
residency with mincore; warm runs each engine once before timing. Engines interleaved per run.
"""
import argparse, csv, ctypes, ctypes.util, decimal, glob, hashlib, io, json, mmap, os
import platform, statistics, subprocess, sys, tempfile, time

Q = {q: open(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..",
                          "crates", "burrmill-bench", "tpch", f"{q}.sql")).read().strip().rstrip(";")
     for q in ("q1", "q3", "q5", "q6", "q9", "q18")}
TABLES = ("customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier")

libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
libc.mmap.restype = ctypes.c_void_p
libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int,
                      ctypes.c_int, ctypes.c_long]
libc.msync.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p]
MS_INVALIDATE = 2


def evict(files):
    resident = total = 0
    for f in files:
        fd = os.open(f, os.O_RDONLY)
        n = os.fstat(fd).st_size
        p = libc.mmap(None, n, mmap.PROT_READ, mmap.MAP_SHARED, fd, 0)
        os.close(fd)
        if p in (None, ctypes.c_void_p(-1).value) or libc.msync(p, n, MS_INVALIDATE):
            raise OSError(ctypes.get_errno(), f"cannot evict {f}")
        pages = (n + mmap.PAGESIZE - 1) // mmap.PAGESIZE
        vec = ctypes.create_string_buffer(pages)
        if libc.mincore(p, n, vec):
            raise OSError(ctypes.get_errno(), "mincore")
        resident += sum(b & 1 for b in vec.raw[:pages])
        total += pages
        libc.munmap(p, n)
    return resident / total


def timed(cmd):
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        t = time.perf_counter()
        p = subprocess.Popen(cmd, stdout=out, stderr=err)
        _, status, usage = os.wait4(p.pid, 0)
        ms = (time.perf_counter() - t) * 1000
        p.returncode = os.waitstatus_to_exitcode(status)
        out.seek(0)
        err.seek(0)
        if p.returncode:
            raise RuntimeError(f"{cmd[0]} exit {p.returncode}: {err.read()[:600]!r}")
        rss = usage.ru_maxrss / (1024 if sys.platform == "linux" else 1) / 2**20
        return ms, rss, out.read().decode()


def cell(s):
    try:
        d = decimal.Decimal(s)
        return "nan" if d.is_nan() else d.normalize()
    except decimal.InvalidOperation:
        return s


def rows(text):
    return [[cell(c) for c in r] or [""] for r in csv.reader(io.StringIO(text))][1:]


def table_path(data, t):
    for p in (os.path.join(data, t + ".parquet"), os.path.join(data, t)):
        if os.path.exists(p):
            return p
    raise SystemExit(f"no {t} under {data}")


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--data", required=True)
    a.add_argument("--duckdb", required=True)
    a.add_argument("--burrmill", action="append", default=[], metavar="LABEL=BIN")
    a.add_argument("--blood")
    a.add_argument("--queries", default="q1,q3,q5,q6,q9,q18")
    a.add_argument("--runs", type=int, default=10)
    a.add_argument("--threads", type=int, nargs="+", default=[1, 8])
    a.add_argument("--caches", nargs="+", default=["cold", "warm"])
    a.add_argument("--out", required=True)
    a = a.parse_args()
    files = sorted(glob.glob(os.path.join(a.data, "**", "*.parquet"), recursive=True))
    builds = [b.split("=", 1) for b in a.burrmill]
    paths = {t: table_path(a.data, t) for t in TABLES}

    def engines(q, n):
        views = " ".join(
            f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{paths[t]}/**/*.parquet');"
            if os.path.isdir(paths[t]) else
            f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{paths[t]}');"
            for t in TABLES)
        e = {"duckdb": [a.duckdb, "-csv", "-nullvalue", "", "-c", f"set threads={n}; {views} {Q[q]}"]}
        for label, binary in builds:
            e[label] = [binary, "q", Q[q]] + [f"{t}={paths[t]}" for t in TABLES] + [
                "--format", "csv", "--threads", str(n)]
        if a.blood and q in ("q1", "q6"):
            e["blood"] = [a.blood, q, paths["lineitem"], "--threads", str(n)]
        return e

    expected = {q: rows(timed(engines(q, 8)["duckdb"])[2]) for q in a.queries.split(",")}
    result = {"host": platform.platform(), "cpus": os.cpu_count(), "runs": a.runs,
              "load_before": os.getloadavg(),
              "binaries": {name: {"path": p, "bytes": os.path.getsize(p), "sha256": sha256(p)}
                           for name, p in [("duckdb", a.duckdb), *builds]
                           + ([("blood", a.blood)] if a.blood else [])},
              "data": {os.path.relpath(f, a.data): sha256(f) for f in files},
              "queries": Q, "rows": [], "wrong": []}
    for q in a.queries.split(","):
        for n in a.threads:
            for cache in a.caches:
                e = engines(q, n)
                samples = {name: [] for name in e}
                residency = 0.0
                if cache == "warm":
                    for cmd in e.values():
                        timed(cmd)
                for _ in range(a.runs):
                    for name, cmd in e.items():
                        if cache == "cold":
                            residency = max(residency, evict(files))
                        ms, rss, out = timed(cmd)
                        samples[name].append((ms, rss))
                        if name != "blood" and rows(out) != expected[q]:
                            result["wrong"].append([q, n, cache, name, out])
                for name, s in samples.items():
                    ms = [x[0] for x in s]
                    row = {"query": q, "threads": n, "cache": cache, "engine": name,
                           "median_ms": round(statistics.median(ms), 1),
                           "min_ms": round(min(ms), 1), "max_ms": round(max(ms), 1),
                           "peak_rss_mib": round(max(x[1] for x in s)),
                           "samples_ms": [round(x, 2) for x in ms]}
                    if cache == "cold":
                        row["max_resident_after_evict"] = residency
                    result["rows"].append(row)
                    print(f"{q} {n}t {cache:4} {name:8} {row['median_ms']:8.1f} "
                          f"({row['min_ms']:.1f}-{row['max_ms']:.1f}) {row['peak_rss_mib']} MiB",
                          flush=True)
    result["load_after"] = os.getloadavg()
    with open(a.out, "w") as f:
        json.dump(result, f, indent=1)
    print("wrong answers:", len(result["wrong"]))
    sys.exit(1 if result["wrong"] else 0)


if __name__ == "__main__":
    main()
