#!/usr/bin/env python3
"""Parity and same-host TPC-H SF10 Q6 benchmark for burrmill's Blood kernel feature.

Usage:
  parity_and_bench.py parity  --rust BIN --blood BIN --burrmill BIN --bb BIN --duckdb BIN \
      --sf1 DIR --sf10 DIR --out receipts.json
  parity_and_bench.py bench   --rust BIN --blood BIN --burrmill BIN --bb BIN --duckdb BIN \
      --sf10 DIR --out receipts.json [--runs 10]

Every timed run is a fresh process, decode included. Cold evicts the input files from the page
cache with msync(MS_INVALIDATE). Answers are checked before any timing is used.
"""
import argparse, ctypes, glob, hashlib, json, math, os, re, shutil, statistics, subprocess, sys, tempfile, time

Q6_WHERE = ("l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' year "
            "AND l_discount BETWEEN 0.06 - 0.01 AND 0.06 + 0.01 AND l_quantity < 24")
Q6_SQL = ("SELECT sum(l_extendedprice * l_discount) AS revenue FROM lineitem WHERE " + Q6_WHERE)
PAGE = os.sysconf("SC_PAGE_SIZE")
libc = ctypes.CDLL(None)
libc.mmap.restype = ctypes.c_void_p
libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
MS_INVALIDATE = 2


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run(cmd, timeout=600):
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)


def timed_run(cmd):
    t0 = time.perf_counter()
    r = subprocess.run(["/usr/bin/time", "-l"] + cmd, capture_output=True, text=True)
    wall = time.perf_counter() - t0
    if r.returncode != 0:
        raise RuntimeError(f"command failed ({r.returncode}): {' '.join(cmd)}\n{r.stderr[-2000:]}")
    m = re.search(r"(\d+)\s+maximum resident set size", r.stderr)
    rss = int(m.group(1)) if m else 0
    return wall * 1000.0, rss, r.stdout, r.stderr


def evict(files):
    resident = total = 0
    for path in files:
        size = os.path.getsize(path)
        fd = os.open(path, os.O_RDONLY)
        os.fsync(fd)
        at = libc.mmap(None, size, 1, 1, fd, 0)
        os.close(fd)
        if at in (None, ctypes.c_void_p(-1).value):
            raise OSError(ctypes.get_errno(), "mmap")
        if libc.msync(at, size, MS_INVALIDATE) != 0:
            raise OSError(ctypes.get_errno(), "msync")
        pages = (size + PAGE - 1) // PAGE
        vec = ctypes.create_string_buffer(pages)
        if libc.mincore(at, size, vec) != 0:
            raise OSError(ctypes.get_errno(), "mincore")
        resident += sum(b & 1 for b in vec.raw[:pages])
        total += pages
        libc.munmap(ctypes.c_void_p(at), size)
    return resident / total if total else 0.0


def canon_decimal(text, scale=4):
    text = text.strip()
    if text in ("", "\\N", "NULL", "None"):
        return None
    sign = -1 if text.startswith("-") else 1
    text = text.lstrip("+-")
    whole, _, frac = text.partition(".")
    frac = (frac + "0" * scale)[:scale]
    return sign * int(whole + frac)


def engine_answer(engine, out, stderr):
    if engine == "blood-q6":
        line = out.strip().splitlines()[-1].strip()
        return None if line == "\\N" else int(line)
    if engine == "burrmill-blood":
        line = out.strip().splitlines()[-1].strip()
        return None if line == "\\N" else int(line)
    if engine == "duckdb":
        lines = [l for l in out.strip().splitlines() if l.strip()]
        return canon_decimal(lines[-1])
    if engine == "burrmill":
        lines = [l for l in out.strip().splitlines() if l.strip() and l.strip() != "revenue"]
        return canon_decimal(lines[-1])
    raise ValueError(engine)


def commands(args, parquet_glob, lineitem_arg, threads):
    sql_parquet = Q6_SQL.replace("FROM lineitem", f"FROM read_parquet('{parquet_glob}')")
    return {
        "rust": (["blood-q6", "--threads", str(threads), lineitem_arg if os.path.isdir(lineitem_arg) else os.path.dirname(lineitem_arg)], "blood-q6"),
        "blood": (["blood-q6", "--threads", str(threads), lineitem_arg if os.path.isdir(lineitem_arg) else os.path.dirname(lineitem_arg)], "blood-q6"),
    }


def query_cmds(args, parquet_glob, table_arg, threads):
    sql_parquet = Q6_SQL.replace("FROM lineitem", f"FROM read_parquet('{parquet_glob}')")
    return {
        "rust": ("blood-q6", [args.rust, "--threads", str(threads), table_arg]),
        "blood": ("blood-q6", [args.blood, "--threads", str(threads), table_arg]),
        "duckdb": ("duckdb", [args.duckdb, "-no-agent", "-csv", "-nullvalue", "\\N", "-c", f"SET threads={threads}; {sql_parquet}"]),
        "burrmill": ("burrmill", [args.burrmill, "q", Q6_SQL, f"lineitem={table_arg}", "--threads", str(threads)]),
        "burrmill-blood": ("burrmill-blood", [args.bb, "q6", table_arg, "--threads", str(threads)]),
    }


def make_edges(duck, root):
    cases = {
        "empty": "CREATE TABLE lineitem(l_shipdate DATE, l_discount DECIMAL(15,2), l_quantity DECIMAL(15,2), l_extendedprice DECIMAL(15,2));",
        "single_hit": ("INSERT INTO lineitem VALUES (DATE '1994-06-01', 0.06, 1.00, 123456.78);"),
        "single_miss": ("INSERT INTO lineitem VALUES (DATE '1995-01-01', 0.06, 1.00, 123456.78);"),
        "all_null": ("INSERT INTO lineitem SELECT NULL, NULL, NULL, NULL FROM range(200);"),
        "nulls_mixed": ("INSERT INTO lineitem SELECT CASE WHEN i%2=0 THEN DATE '1994-06-01' END, "
                        "CASE WHEN i%3=0 THEN 0.06 END, CASE WHEN i%5=0 THEN 23.99 END, "
                        "CASE WHEN i%7=0 THEN (i*13.37)::DECIMAL(15,2) END FROM range(300) t(i);"),
        "boundaries": ("INSERT INTO lineitem VALUES (DATE '1993-12-31', 0.05, 23.99, 0.01),"
                       "(DATE '1994-01-01', 0.05, 23.99, 9999999999999.99),"
                       "(DATE '1994-12-31', 0.07, 23.99, -9999999999999.99),"
                       "(DATE '1995-01-01', 0.07, 23.99, 1.00),"
                       "(DATE '1994-06-01', 0.04, 23.99, 1.00),"
                       "(DATE '1994-06-01', 0.08, 23.99, 1.00),"
                       "(DATE '1994-06-01', 0.06, 24.00, 1.00),"
                       "(DATE '1994-06-01', 0.06, 0.00, 1.00);"),
        "skewed": ("INSERT INTO lineitem SELECT DATE '1994-06-01', 0.07, 0.00, 777.77 FROM range(5000);"),
    }
    out = {}
    for name, insert in cases.items():
        d = os.path.join(root, name)
        os.makedirs(d, exist_ok=True)
        script = ("SET threads=1; CREATE TABLE lineitem(l_shipdate DATE, l_discount DECIMAL(15,2), "
                  "l_quantity DECIMAL(15,2), l_extendedprice DECIMAL(15,2)); " + insert +
                  f" COPY lineitem TO '{d}/lineitem.1.parquet' (FORMAT parquet);")
        r = run([duck, "-no-agent", "-c", script])
        if r.returncode != 0:
            raise RuntimeError(f"make edge {name}: {r.stderr}")
        out[name] = os.path.join(d, "lineitem.1.parquet")
    return out


def parity(args, out_path):
    edges = make_edges(args.duckdb, tempfile.mkdtemp(prefix="bk-edges-"))
    datasets = {
        "sf1": (args.sf1, os.path.join(args.sf1, "lineitem")),
        "sf10": (args.sf10, os.path.join(args.sf10, "lineitem")),
    }
    for name, path in edges.items():
        datasets[f"edge_{name}"] = (path, path)
    res = {"cases": {}, "totals": {}}
    totals = {"passed": 0, "cases": 0}
    for name, (pattern_source, table_arg) in datasets.items():
        parquet_glob = (os.path.join(glob.escape(pattern_source), "*.parquet")
                        if os.path.isdir(pattern_source) else pattern_source)
        # For one-file edge cases, place them in a directory so every engine sees the same path shape.
        if os.path.isfile(table_arg):
            dirpath = os.path.dirname(table_arg)
            run_arg = dirpath
            glob_arg = os.path.join(glob.escape(dirpath), "*.parquet")
        else:
            run_arg = table_arg
            glob_arg = parquet_glob
        sql_glob = glob_arg
        base = query_cmds(args, sql_glob, run_arg, 1)
        ans = {}
        for eng, (kind, cmd) in base.items():
            r = run(cmd)
            if r.returncode != 0:
                ans[eng] = f"ERROR: {r.stderr.strip().splitlines()[-1] if r.stderr.strip() else r.returncode}"
            else:
                try:
                    ans[eng] = engine_answer(kind, r.stdout, r.stderr)
                except Exception as e:
                    ans[eng] = f"PARSE: {e}"
        ref = ans["duckdb"]
        ok = all(ans[e] == ref for e in ("rust", "blood", "burrmill", "burrmill-blood"))
        totals["passed"] += int(ok)
        totals["cases"] += 1
        res["cases"][name] = {"answers": ans, "agree": ok}
        print(f"parity {name}: {'ok' if ok else 'MISMATCH'} duckdb={ref}")
    res["totals"] = totals
    with open(out_path, "w") as f:
        json.dump(res, f, indent=2, sort_keys=True)
    return 0 if totals["passed"] == totals["cases"] else 1


def stats(xs):
    return {"median": statistics.median(xs), "min": min(xs), "max": max(xs), "n": len(xs)}


def host():
    r = run(["sysctl", "-n", "machdep.cpu.brand_string", "hw.ncpu", "hw.memsize"])
    cpu, ncpu, mem = (r.stdout.strip().splitlines() + ["", "", ""])[:3]
    osv = run(["sw_vers"]).stdout.strip().replace("\n", "; ")
    return {"cpu": cpu, "cpus": int(ncpu), "memory_bytes": int(mem), "os": osv,
            "arch": os.uname().machine}


def bench(args, out_path):
    src = os.path.join(args.sf10, "lineitem")
    files = sorted(glob.glob(os.path.join(src, "*.parquet")))
    parquet_glob = os.path.join(glob.escape(src), "*.parquet")
    versions = {
        "rustc": run(["rustc", "--version"]).stdout.strip(),
        "cargo": run(["cargo", "--version"]).stdout.strip(),
        "blood": run([os.environ.get("BLOOD", os.path.expanduser("~/.blood/bin/blood")), "--version"]).stdout.strip(),
        "duckdb": run([args.duckdb, "-no-agent", "--version"]).stdout.strip(),
        "burrmill": run([args.burrmill, "--version"]).stdout.strip(),
    }
    # Parity before timing.
    ref = None
    engines = {}
    for threads in (1, 8):
        base = query_cmds(args, parquet_glob, src, threads)
        for name, (kind, cmd) in base.items():
            r = run(cmd)
            if r.returncode != 0:
                raise RuntimeError(f"{name} t{threads} failed: {r.stderr[-1000:]}")
            ans = engine_answer(kind, r.stdout, r.stderr)
            if ref is None:
                ref = ans
            if ans != ref:
                raise RuntimeError(f"{name} t{threads}: answer {ans} != {ref}")
            engines.setdefault(name, {})[f"t{threads}"] = {"kind": kind, "cmd": cmd, "answer": ans}
    runs = args.runs
    result = {"host": host(), "load_before": os.getloadavg(), "versions": versions,
              "runs": runs, "flags": {"rustc": "cargo build --release --example blood-q6",
                                      "blood": "cargo build --release --example blood-q6 --features blood-kernels"},
              "answers": {"reference": ref},
              "inputs_sha256": {os.path.basename(f): sha256(f) for f in files},
              "binary_sizes": {"rust": os.path.getsize(args.rust), "blood": os.path.getsize(args.blood),
                               "burrmill": os.path.getsize(args.burrmill), "burrmill-blood": os.path.getsize(args.bb),
                               "duckdb": os.path.getsize(args.duckdb)},
              "engines": {}}
    names = list(engines)
    for mode in ("cold", "warm"):
        for threads in (1, 8):
            got = {f"{n} t{threads}": {"wall_ms": [], "rss": [], "resident": []} for n in names}
            for i in range(runs):
                order = names[i % len(names):] + names[:i % len(names)]
                for name in order:
                    entry = engines[name][f"t{threads}"]
                    if mode == "cold":
                        got[f"{name} t{threads}"]["resident"].append(evict(files))
                    else:
                        run(entry["cmd"])
                    wall, rss, _, _ = timed_run(entry["cmd"])
                    got[f"{name} t{threads}"]["wall_ms"].append(wall)
                    got[f"{name} t{threads}"]["rss"].append(rss)
            for key, v in got.items():
                result["engines"].setdefault(key, {})[mode] = {
                    "wall_ms": stats(v["wall_ms"]), "peak_rss_bytes": max(v["rss"]),
                    "resident_max": max(v["resident"]) if v["resident"] else None}
    result["load_after"] = os.getloadavg()
    with open(out_path, "w") as f:
        json.dump(result, f, indent=2, sort_keys=True)
    print(f"host: {result['host']['cpu']} cpus={result['host']['cpus']} os={result['host']['os']}")
    print(f"load before/after: {result['load_before'][:1]} / {result['load_after'][:1]}; answer {ref}")
    for key, v in sorted(result["engines"].items()):
        c, w = v["cold"]["wall_ms"], v["warm"]["wall_ms"]
        print(f"{key:24} cold {c['median']:8.1f} ({c['min']:.1f}-{c['max']:.1f})  "
              f"warm {w['median']:8.1f} ({w['min']:.1f}-{w['max']:.1f})  "
              f"rss {v['warm']['peak_rss_bytes'] / (1 << 20):.0f} MiB")
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["parity", "bench"])
    ap.add_argument("--rust", required=True)
    ap.add_argument("--blood", required=True)
    ap.add_argument("--burrmill", required=True)
    ap.add_argument("--bb", required=True)
    ap.add_argument("--duckdb", required=True)
    ap.add_argument("--sf1", default=os.path.expanduser("~/.cache/bkspike-job-a27/data/sf1"))
    ap.add_argument("--sf10", default=os.path.expanduser("~/.cache/bkspike-job-a27/data/sf10"))
    ap.add_argument("--runs", type=int, default=10)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    sys.exit(parity(args, args.out) if args.mode == "parity" else bench(args, args.out))


if __name__ == "__main__":
    main()
