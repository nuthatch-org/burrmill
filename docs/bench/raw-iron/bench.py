#!/usr/bin/env python3
"""TPC-H Q1 and Q6 over lineitem Parquet, a fresh process per run, decode included.

bench.py --data DIR --duckdb BIN --burrmill LABEL=BIN [--burrmill ...] [--blood BIN] --out FILE.json

"cold" drops the input files from the page cache with msync(MS_INVALIDATE) before every run and
checks residency with mincore; binaries and libraries stay cached. Exits 1 on any wrong answer.
"""
import argparse, csv, ctypes, ctypes.util, decimal, glob, hashlib, io, json, mmap, os
import platform, statistics, subprocess, sys, tempfile, time

Q = {
    "q1": "select l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice), "
          "sum(l_extendedprice * (1 - l_discount)), "
          "sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)), avg(l_quantity), "
          "avg(l_extendedprice), avg(l_discount), count(*) from lineitem "
          "where l_shipdate <= date '1998-09-02' group by l_returnflag, l_linestatus "
          "order by l_returnflag, l_linestatus",
    "q6": "select sum(l_extendedprice * l_discount) from lineitem "
          "where l_shipdate >= date '1994-01-01' and l_shipdate < date '1995-01-01' "
          "and l_discount between 0.05 and 0.07 and l_quantity < 24",
}

libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
libc.mmap.restype = ctypes.c_void_p
libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int,
                      ctypes.c_int, ctypes.c_long]
libc.msync.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p]
MS_INVALIDATE = 2


def evict(files):
    """Drop the files from the page cache; returns the fraction of pages still resident."""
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
    # A lone NULL is `""` from one engine and an empty line from the other.
    return [[cell(c) for c in r] or [""] for r in csv.reader(io.StringIO(text))][1:]


def blood_rows(text):
    """Blood prints its own layout; keep the lines that carry values."""
    return [line.strip() for line in text.splitlines() if line.strip()]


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
    a.add_argument("--runs", type=int, default=10)
    a.add_argument("--threads", type=int, nargs="+", default=[1, 8])
    a.add_argument("--out", required=True)
    a = a.parse_args()
    files = sorted(glob.glob(os.path.join(a.data, "**", "*.parquet"), recursive=True))
    table = os.path.dirname(files[0])
    builds = [b.split("=", 1) for b in a.burrmill]

    def engines(q, n):
        sql = Q[q].replace("from lineitem", f"from read_parquet('{table}/*.parquet')")
        e = {"duckdb": [a.duckdb, "-csv", "-c", f"set threads={n}", "-c", sql]}
        for label, binary in builds:
            e[label] = [binary, "q", Q[q], f"lineitem={table}", "--format", "csv",
                        "--threads", str(n)]
        if a.blood:
            e["blood"] = [a.blood, q, table, "--threads", str(n)]
        return e

    expected = {q: rows(timed(engines(q, 8)["duckdb"])[2]) for q in Q}
    result = {
        "host": platform.platform(), "cpus": os.cpu_count(), "runs": a.runs,
        "load_before": os.getloadavg(),
        "binaries": {name: {"path": p, "bytes": os.path.getsize(p), "sha256": sha256(p)}
                     for name, p in [("duckdb", a.duckdb), *builds]
                     + ([("blood", a.blood)] if a.blood else [])},
        "data": {os.path.relpath(f, a.data): sha256(f) for f in files},
        "queries": Q, "rows": [], "wrong": [],
    }
    blood_seen = {}
    for q in Q:
        for n in a.threads:
            for cache in ("cold", "warm"):
                e = engines(q, n)
                samples = {name: [] for name in e}
                residency = 0.0
                if cache == "warm":
                    for cmd in e.values():
                        timed(cmd)
                # Engines are interleaved so that drift in the host's load reaches all of them.
                for _ in range(a.runs):
                    for name, cmd in e.items():
                        if cache == "cold":
                            residency = max(residency, evict(files))
                        ms, rss, out = timed(cmd)
                        samples[name].append((ms, rss))
                        if name == "blood":
                            blood_seen.setdefault(q, set()).add(tuple(blood_rows(out)))
                        elif rows(out) != expected[q]:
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
    result["duckdb_answers"] = {q: [[str(c) for c in r] for r in v] for q, v in expected.items()}
    result["blood_outputs"] = {q: sorted(map(list, v)) for q, v in blood_seen.items()}
    with open(a.out, "w") as f:
        json.dump(result, f, indent=1)
    print("wrong answers:", len(result["wrong"]))
    sys.exit(1 if result["wrong"] else 0)


if __name__ == "__main__":
    main()
