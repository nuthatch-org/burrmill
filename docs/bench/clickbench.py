"""Repeatable ClickBench runner over the published hits.parquet.

Runs all 43 ClickBench statements against Burrmill, DuckDB 2.0.1 and
datafusion-cli 55.3.0 at one thread count, in cold (hit file evicted from the
OS page cache before every run) and warm (one discarded warm-up then fresh
processes sharing the page cache) phases, and compares every engine's answer
with DuckDB's.

Run in a scratch directory, or pass --dir. The published hits.parquet
(14,779,976,446 bytes), queries.sql (DuckDB dialect), and datafusion's
create.sql and queries.sql are fetched from the pinned ClickBench commit if
absent; the hits file is only fetched after a disk-space check. Per-trial CSVs
and the two trial logs land in the directory; per-run JSON lines and the
answer verdicts go to stdout (redirect to results.jsonl).

    BURRMILL=/path/to/burrmill DUCKDB=/path/to/duckdb \
    DFCLI=/path/to/datafusion-cli python3 clickbench.py --dir /tmp/cb-run \
        > /tmp/cb-run/results.jsonl

Environment: BURRMILL, DUCKDB, DFCLI (executable paths), THREADS (8), MEMORY
(2147483648 for Burrmill and DuckDB), WARM_TRIALS (5), COLD_TRIALS (1),
ENGINES (burrmill,duckdb,datafusion). Cold eviction uses msync(MS_INVALIDATE)
on macOS and posix_fadvise(DONTNEED) on Linux, then verifies residency with
mincore; EVICT_CMD, if set, is run instead.
"""
import argparse
import csv
import ctypes
import hashlib
import json
import math
import os
import platform
import re
import shutil
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

HITS_URL = "https://datasets.clickhouse.com/hits_compatible/hits.parquet"
HITS_BYTES = 14779976446
HITS_SHA256 = "a390f6cb782f6aaef278c72fc1dd86c4f30bc843ebab3c159e9bd4d45ddb079f"
CLICKBENCH = "ff9725fc4631d5e17f8af11cb9ab1864c915d170"
RAW = f"https://raw.githubusercontent.com/ClickHouse/ClickBench/{CLICKBENCH}/"
FILES = {
    "queries.sql": (RAW + "duckdb/queries.sql",
                    "274ffe1c4f83baad2fc177bbb6773bbdab0db779faeb2970de8cc531292a5dc6"),
    "df-queries.sql": (RAW + "datafusion/queries.sql",
                       "7dfe5506deaf23e885492745a1533c1337f00d6cf07e3e5793bef20195299673"),
    "df-create.sql": (RAW + "datafusion/create.sql",
                      "6229d04482cab6e0f7b6a7fbe148a74e25b93564b55d38f1f05b5a6b675163d8"),
}
ENGINES = {"burrmill": "B", "duckdb": "D", "datafusion": "F"}

# Compare the CSV rows, ignoring headers, allowing timestamp T/space and
# float noise. Keep tied permutations visible, since SQL may give only a
# partial order.


def normalize(value):
    value = re.sub(r"^(\d{4}-\d{2}-\d{2})T(?=\d{2}:)", r"\1 ", value)
    value = re.sub(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})(?:\.0+)?(?:Z|[+-]00:00)$",
                   r"\1", value)
    return value


def read_csv(path):
    with open(path, newline="", encoding="utf-8", errors="replace") as stream:
        data = csv.reader(stream)
        header = next(data, [])
        rows = [[normalize(v) for v in row] for row in data if row]
    return header, rows


def timestamp_seconds(value):
    """Epoch seconds if value is an integer or a timestamp string, else None."""
    try:
        return int(value)
    except ValueError:
        pass
    try:
        text = normalize(value)
        return int(datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
                   .replace(tzinfo=timezone.utc).timestamp())
    except ValueError:
        return None


def same_cell(a, b, column=""):
    if a == b:
        return True
    if any(c in a + b for c in ".eE"):
        try:
            return math.isclose(float(a), float(b), rel_tol=1e-12)
        except ValueError:
            pass
    if column.lower() == "eventtime":
        # datafusion-cli's official view leaves EventTime as epoch seconds
        # while DuckDB's and Burrmill's convert it to a timestamp.
        x, y = timestamp_seconds(a), timestamp_seconds(b)
        if x is not None and y is not None:
            return x == y
    return False


def same_rows(left, right, columns):
    return len(left) == len(right) and all(
        len(a) == len(b) and all(same_cell(x, y, c)
                                 for x, y, c in zip(a, b, columns))
        for a, b in zip(left, right)
    )


def align(header, rows, target):
    if header == target:
        return rows
    if len(header) != len(target):
        return None
    if set(header) == set(target):
        index = {name: i for i, name in enumerate(header)}
        return [[row[index[name]] for name in target] for row in rows]
    # Generated column names differ between engines; rows stay in file order.
    return rows


def compare(left, right):
    left_header, left_rows = left
    right_header, right_rows = right
    aligned = align(left_header, left_rows, right_header)
    if aligned is None:
        return "columns differ"
    columns = right_header or [""] * len(right_rows[0] if right_rows else [])
    if same_rows(aligned, right_rows, columns):
        return "match"
    if same_rows(sorted(aligned), sorted(right_rows), columns):
        return "order differs"
    return "rows differ"


# --- page cache residency and eviction -------------------------------------------------

_libc = ctypes.CDLL(None)
_libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int,
                       ctypes.c_int, ctypes.c_int, ctypes.c_long]
_libc.mmap.restype = ctypes.c_void_p
_libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
_libc.munmap.restype = ctypes.c_int
_libc.msync.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
_libc.msync.restype = ctypes.c_int
_libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p]
_libc.mincore.restype = ctypes.c_int
try:
    _libc.posix_fadvise.argtypes = [ctypes.c_int, ctypes.c_long, ctypes.c_long, ctypes.c_int]
    _libc.posix_fadvise.restype = ctypes.c_int
except AttributeError:
    pass

PROT_READ, MAP_SHARED = 1, 1
MS_INVALIDATE = 2
POSIX_FADV_DONTNEED = 4
PAGE = os.sysconf("SC_PAGE_SIZE")


def resident_fraction(path):
    """Share of the file's pages resident in the OS page cache, from mincore."""
    size = path.stat().st_size
    fd = os.open(path, os.O_RDONLY)
    try:
        addr = _libc.mmap(None, size, PROT_READ, MAP_SHARED, fd, 0)
        if addr == ctypes.c_void_p(-1).value:
            raise OSError("mmap failed")
        try:
            n = (size + PAGE - 1) // PAGE
            vec = ctypes.create_string_buffer(n)
            if _libc.mincore(ctypes.c_void_p(addr), size, vec) != 0:
                raise OSError("mincore failed")
            resident = sum(1 for b in vec.raw if b & 1)
        finally:
            _libc.munmap(addr, size)
    finally:
        os.close(fd)
    return resident / max(n, 1)


def evict(path):
    """Evict path's pages from the OS page cache; returns (before, after)."""
    before = resident_fraction(path)
    if before == 0:
        return before, 0.0
    size = path.stat().st_size
    override = os.environ.get("EVICT_CMD")
    if override:
        subprocess.run(override, shell=True, check=True)
    elif sys.platform == "darwin":
        fd = os.open(path, os.O_RDONLY)
        try:
            addr = _libc.mmap(None, size, PROT_READ, MAP_SHARED, fd, 0)
            if addr == ctypes.c_void_p(-1).value:
                raise OSError("mmap failed")
            try:
                if _libc.msync(ctypes.c_void_p(addr), size, MS_INVALIDATE) != 0:
                    raise OSError("msync(MS_INVALIDATE) failed")
            finally:
                _libc.munmap(addr, size)
        finally:
            os.close(fd)
    elif sys.platform.startswith("linux"):
        fd = os.open(path, os.O_RDONLY)
        try:
            if _libc.posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED) != 0:
                raise OSError("posix_fadvise(DONTNEED) failed")
        finally:
            os.close(fd)
    else:
        raise SystemExit("no page-cache eviction for this platform; set EVICT_CMD")
    after = resident_fraction(path)
    if after > 0.05:
        raise SystemExit(f"refusing to time cold: {after:.1%} of {path} still resident")
    return before, after


# --- setup ------------------------------------------------------------------------------

def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def fetch(url, path, digest=None):
    tmp = path.with_suffix(path.suffix + ".part")
    with urllib.request.urlopen(url) as response, open(tmp, "wb") as out:
        shutil.copyfileobj(response, out, 1 << 20)
    if digest and sha256(tmp) != digest:
        tmp.unlink()
        raise SystemExit(f"{path.name}: sha256 mismatch after download")
    tmp.replace(path)


def preflight(directory, verify_data):
    directory.mkdir(parents=True, exist_ok=True)
    data = directory / "hits.parquet"
    free = shutil.disk_usage(directory).free
    need = (HITS_BYTES if not data.exists() else 0) + (25 << 30)
    print(json.dumps(dict(event="disk", free_bytes=free, required_bytes=need)), flush=True)
    if free < need:
        raise SystemExit(f"not enough disk space: {free} free, need {need}")
    if not data.exists():
        print(json.dumps(dict(event="download", url=HITS_URL, bytes=HITS_BYTES)), flush=True)
        tmp = directory / "hits.parquet.part"
        with urllib.request.urlopen(HITS_URL) as response, open(tmp, "wb") as out:
            shutil.copyfileobj(response, out, 1 << 20)
        if tmp.stat().st_size != HITS_BYTES:
            tmp.unlink()
            raise SystemExit("hits.parquet: downloaded size differs")
        tmp.replace(data)
    if data.stat().st_size != HITS_BYTES:
        raise SystemExit(f"hits.parquet: {data.stat().st_size} bytes, expected {HITS_BYTES}")
    if verify_data and sha256(data) != HITS_SHA256:
        raise SystemExit("hits.parquet: sha256 differs from the published file")
    for name, (url, digest) in FILES.items():
        path = directory / name
        if not path.exists():
            fetch(url, path, digest)
        if sha256(path) != digest:
            raise SystemExit(f"{name}: sha256 differs from ClickBench {CLICKBENCH}")
    return data


def memory_label(memory):
    return f"{memory >> 30}GiB" if memory % (1 << 30) == 0 else f"{memory}B"


def engine_command(engine, sql, q, args, directory):
    if engine == "burrmill":
        view = ("WITH hits AS (SELECT * EXCLUDE(EventDate, EventTime), "
                "DATE '1970-01-01' + CAST(EventDate AS INTEGER) AS EventDate, "
                "{} AS EventTime FROM raw_hits) ")
        return [args.burrmill, "q",
                view.format("to_timestamp_seconds(EventTime)") + sql,
                "raw_hits=hits.parquet", "--threads", str(args.threads),
                "--memory", str(args.memory), "--format", "csv"]
    if engine == "duckdb":
        setup = (f"SET threads={args.threads}; "
                 f"SET memory_limit='{memory_label(args.memory)}'; "
                 "CREATE VIEW raw_hits AS SELECT * FROM 'hits.parquet'; ")
        view = ("WITH hits AS (SELECT * EXCLUDE(EventDate, EventTime), "
                "DATE '1970-01-01' + CAST(EventDate AS INTEGER) AS EventDate, "
                "{} AS EventTime FROM raw_hits) ")
        sql = setup + view.format("make_timestamp(EventTime * 1000000)") + sql
        return [args.duckdb, "-no-agent", "-csv", "-c", sql]
    if engine == "datafusion":
        create = (directory / "df-create.sql").read_text()
        script = (f"SET datafusion.execution.target_partitions = {args.threads};\n"
                  f"{create}\n{sql}\n")
        path = directory / f".clickbench-q{q}.sql"
        path.write_text(script)
        return [args.dfcli, "--quiet", "--format", "csv", "-f", str(path)]
    raise SystemExit(f"unknown engine {engine}")


def run_once(engine, command, out_path, directory):
    load = os.getloadavg()[0]
    start = time.perf_counter()
    result = subprocess.run(command, cwd=directory, capture_output=True)
    seconds = time.perf_counter() - start
    stdout = result.stdout
    error = ""
    if engine == "datafusion":
        # --quiet leaves stdout as the query's CSV; the CLI exits 0 on SQL
        # errors and reports them on stderr.
        out_path.write_bytes(stdout)
        if result.stderr.strip():
            error = result.stderr.decode(errors="replace").strip()
        elif result.returncode:
            error = f"exit {result.returncode}"
    else:
        out_path.write_bytes(stdout)
        if result.returncode:
            error = result.stderr.decode(errors="replace").strip() or f"exit {result.returncode}"
    return dict(seconds=seconds, load=load, code=result.returncode,
                error=error.splitlines()[0] if error else "")


class TrialLog:
    def __init__(self, path, fields):
        self.stream = open(path, "w", newline="")
        self.writer = csv.writer(self.stream)
        self.writer.writerow(fields)
        self.stream.flush()

    def write(self, fields):
        self.writer.writerow(fields)
        self.stream.flush()

    def close(self):
        self.stream.close()


def write_row(log, fields):
    log.write(fields)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dir", default=".")
    parser.add_argument("--threads", type=int, default=int(os.environ.get("THREADS", 8)))
    parser.add_argument("--memory", type=int, default=int(os.environ.get("MEMORY", 2 << 30)))
    parser.add_argument("--warm-trials", type=int,
                        default=int(os.environ.get("WARM_TRIALS", 5)))
    parser.add_argument("--cold-trials", type=int,
                        default=int(os.environ.get("COLD_TRIALS", 1)))
    parser.add_argument("--engines", default=os.environ.get("ENGINES", "burrmill,duckdb,datafusion"))
    parser.add_argument("--queries", default="all", help="all or comma-separated 1..43")
    parser.add_argument("--verify-data", action="store_true")
    parser.add_argument("--burrmill", default=os.environ.get("BURRMILL", "burrmill"))
    parser.add_argument("--duckdb", default=os.environ.get("DUCKDB", "duckdb"))
    parser.add_argument("--dfcli", default=os.environ.get("DFCLI", "datafusion-cli"))
    args = parser.parse_args()

    directory = Path(args.dir).resolve()
    data = preflight(directory, args.verify_data)
    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    for engine in engines:
        if engine not in ENGINES:
            raise SystemExit(f"unknown engine {engine}")
    duckdb_version = subprocess.check_output(
        [args.duckdb, "-no-agent", "--version"], text=True).strip()
    if "v2.0.1" not in duckdb_version:
        raise SystemExit(f"expected DuckDB v2.0.1, got: {duckdb_version}")
    df_version = ""
    try:
        df_version = subprocess.check_output(
            [args.dfcli, "--version"], text=True, stderr=subprocess.STDOUT).strip()
    except Exception:
        pass
    burrmill_version = ""
    try:
        burrmill_version = subprocess.check_output(
            [args.burrmill, "--version"], text=True, stderr=subprocess.STDOUT).strip()
    except Exception:
        pass
    print(json.dumps(dict(event="meta", threads=args.threads, memory=args.memory,
                          warm_trials=args.warm_trials, cold_trials=args.cold_trials,
                          host=platform.platform(), machine=platform.machine(),
                          cpus=os.cpu_count(),
                          duckdb=duckdb_version, datafusion_cli=df_version,
                          burrmill=burrmill_version,
                          queries=sha256(directory / "queries.sql"))), flush=True)

    queries = (directory / "queries.sql").read_text().splitlines()
    df_queries = (directory / "df-queries.sql").read_text().splitlines()
    if len(queries) != 43 or len(df_queries) != 43:
        raise SystemExit("expected 43 statements in each query file")
    if args.queries == "all":
        wanted = list(range(1, 44))
    else:
        wanted = [int(x) for x in args.queries.split(",")]
    sql_for = lambda engine, q: (df_queries if engine == "datafusion" else queries)[q - 1]

    header = ["query", "engine", "trial", "ms", "load1", "exit", "error"]
    warm_log = TrialLog(directory / "clickbench-trials.csv", header) \
        if args.warm_trials > 0 else None
    cold_log = TrialLog(directory / "clickbench-cold-trials.csv",
                        header + ["resident_before", "resident_after"]) \
        if args.cold_trials > 0 else None

    runs = {}
    failed = {}

    def rotated(items, offset):
        if not items:
            return []
        k = offset % len(items)
        return items[k:] + items[:k]

    def record(log, phase, q, engine, trial, rec, resident=None):
        key = (q, engine, phase, trial)
        runs[key] = rec
        if log:
            fields = [q, ENGINES[engine], trial, f"{rec['seconds'] * 1000:.3f}",
                      f"{rec['load']:.2f}", rec["code"], rec["error"]]
            if resident:
                fields += [f"{resident[0]:.3f}", f"{resident[1]:.3f}"]
            write_row(log, fields)
        print(json.dumps(dict(q=q, engine=ENGINES[engine], phase=phase, trial=trial,
                              seconds=rec["seconds"], load=rec["load"], code=rec["code"],
                              error=rec["error"])), flush=True)

    for q in wanted:
        known_failed = set()
        # Warm phase: one discarded warm-up per engine, then interleaved timed trials.
        if args.warm_trials > 0:
            for engine in engines:
                cmd = engine_command(engine, sql_for(engine, q), q, args, directory)
                rec = run_once(engine, cmd, directory / f"{q}-{ENGINES[engine]}-0.csv", directory)
                record(warm_log, "warm", q, engine, 0, rec)
                if rec["error"]:
                    known_failed.add(engine)
                    failed[(q, engine)] = rec["error"]
            active = [e for e in engines if e not in known_failed]
            for trial in range(1, args.warm_trials + 1):
                for engine in rotated(active, q + trial):
                    if engine in known_failed:
                        continue
                    cmd = engine_command(engine, sql_for(engine, q), q, args, directory)
                    rec = run_once(engine, cmd,
                                   directory / f"{q}-{ENGINES[engine]}-{trial}.csv", directory)
                    record(warm_log, "warm", q, engine, trial, rec)
                    if rec["error"]:
                        known_failed.add(engine)
                        failed.setdefault((q, engine), rec["error"])
        # Cold phase: evict before every fresh process; engines that already
        # failed the query are recorded as unsupported and not run cold.
        if args.cold_trials > 0:
            for trial in range(args.cold_trials):
                for engine in rotated(engines, q + trial):
                    if engine in known_failed:
                        continue
                    resident = evict(data)
                    cmd = engine_command(engine, sql_for(engine, q), q, args, directory)
                    rec = run_once(engine, cmd,
                                   directory / f"{q}-{ENGINES[engine]}-cold-{trial}.csv", directory)
                    record(cold_log, "cold", q, engine, trial, rec, resident)
                    if rec["error"]:
                        known_failed.add(engine)
                        failed.setdefault((q, engine), rec["error"])

    for log in (warm_log, cold_log):
        if log:
            log.close()

    # Compare every engine's best measured answer with DuckDB's. Prefer the
    # fastest timed warm run (trial >= 1), else any successful warm run, else cold.
    def best_answer(q, engine):
        phase = "warm" if args.warm_trials > 0 else "cold"
        candidates = [(t, rec) for (qq, ee, pp, t), rec in runs.items()
                      if qq == q and ee == engine and pp == phase and not rec["error"]
                      and rec["code"] == 0 and (t >= 1 if phase == "warm" else True)]
        if not candidates and phase == "warm":
            candidates = [(t, rec) for (qq, ee, pp, t), rec in runs.items()
                          if qq == q and ee == engine and pp == phase and not rec["error"]
                          and rec["code"] == 0]
        if not candidates:
            return None, None
        trial, _ = min(candidates, key=lambda pair: pair[1]["seconds"])
        suffix = f"{q}-{ENGINES[engine]}-{trial}.csv" if phase == "warm" \
            else f"{q}-{ENGINES[engine]}-cold-{trial}.csv"
        return trial, directory / suffix

    for q in wanted:
        answers = {}
        verdicts = {}
        for engine in engines:
            trial, path = best_answer(q, engine)
            if path is not None and path.exists():
                try:
                    header, rows = read_csv(path)
                    answers[engine] = (header, rows)
                    verdicts[engine] = dict(rows=len(rows))
                except Exception as error:
                    verdicts[engine] = dict(error=f"unreadable CSV: {error}")
            elif (q, engine) in failed:
                verdicts[engine] = dict(error=failed[(q, engine)])
            else:
                verdicts[engine] = dict(error="no successful answer")
        duck = answers.get("duckdb")
        for engine in engines:
            if engine == "duckdb":
                continue
            if "error" in verdicts[engine]:
                verdicts[engine]["verdict"] = "error"
            elif duck is None:
                verdicts[engine]["verdict"] = "no duckdb answer"
            else:
                verdicts[engine]["verdict"] = compare(answers[engine], duck)
        print(json.dumps(dict(q=q, comparison=verdicts)), flush=True)


if __name__ == "__main__":
    main()
