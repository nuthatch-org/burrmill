"""ClickBench Q30 (#385, #634): make its fixture and time two burrmill binaries in pairs.

    clickbench-q30.py fixture OUT.parquet [--duckdb PATH]
    clickbench-q30.py run DATA BEFORE AFTER [--full] [--pairs N] [--duckdb PATH]

The fixture is built from clickbench-q30-widths.csv, the count of each ResolutionWidth in the full
hits.parquet, scaled to about 10M rows with every value kept and the rows in a fixed permutation.
Q30 has no filter and no keys, so all rows are selected. With --full, DATA is the published
hits.parquet. Peak memory is the child's maximum resident set (Linux, KiB).
"""
import argparse
import csv
import io
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROWS = 10_000_000
THREADS = 8
MEMORY = 2 << 30

SUMS = ", ".join(["SUM(ResolutionWidth)"]
                 + [f"SUM(ResolutionWidth + {i})" for i in range(1, 90)])
# The full file stores EventDate and EventTime as integers; this is #634's driver's view.
VIEW = ("WITH hits AS (SELECT * EXCLUDE(EventDate, EventTime), "
        "DATE '1970-01-01' + CAST(EventDate AS INTEGER) AS EventDate, "
        "{} AS EventTime FROM raw_hits) ")


def duckdb(exe, sql):
    return [exe, "-no-agent", "-csv", "-c", sql]


def fixture(out, exe):
    widths = Path(__file__).with_name("clickbench-q30-widths.csv")
    sql = f"""SET threads=1;
    COPY (
      WITH h AS (SELECT w, n, sum(n) OVER () AS total FROM read_csv('{widths}')),
      e AS (SELECT w, row_number() OVER (ORDER BY w, k) - 1 AS i
            FROM h, range(greatest(1, round(n * {ROWS} / total::DOUBLE))::BIGINT) t(k))
      SELECT w::SMALLINT AS ResolutionWidth FROM e
      ORDER BY (i * 7368787) % (SELECT count(*) FROM e)
    ) TO '{out}' (FORMAT parquet, COMPRESSION snappy, ROW_GROUP_SIZE 442368)"""
    subprocess.run(duckdb(exe, sql), check=True)


def measure(command):
    """Wall milliseconds, peak RSS in KiB, and the CSV's data row."""
    with tempfile.TemporaryFile() as out:
        start = time.perf_counter()
        child = subprocess.Popen(command, stdout=out)
        _, status, usage = os.wait4(child.pid, 0)
        ms = (time.perf_counter() - start) * 1000
        child.returncode = os.waitstatus_to_exitcode(status)
        if child.returncode:
            sys.exit(f"exit {child.returncode}: {command[0]}")
        out.seek(0)
        rows = list(csv.reader(io.TextIOWrapper(out, newline="")))
    return ms, usage.ru_maxrss, rows[1:]


def run(a):
    if a.full:
        source = "raw_hits"
        prefix = VIEW.format("to_timestamp_seconds(EventTime)")
        duck = VIEW.format("make_timestamp(EventTime * 1000000)")
    else:
        source, prefix, duck = "hits", "", ""
    query = f"SELECT {SUMS} FROM hits"
    a.before, a.after = (str(Path(p).resolve()) for p in (a.before, a.after))

    def burrmill(exe):
        return [exe, "q", prefix + query, f"{source}={a.data}", "--threads", str(THREADS),
                "--memory", str(MEMORY), "--format", "csv"]

    setup = (f"SET threads={THREADS}; SET memory_limit='2GiB'; "
             f"CREATE VIEW {source} AS SELECT * FROM '{a.data}'; ")
    commands = {"before": burrmill(a.before), "after": burrmill(a.after),
                "duckdb": duckdb(a.duckdb, setup + duck + query)}
    for command in commands.values():
        measure(command)  # one discarded warm-up each
    reference = measure(commands["duckdb"])[2]
    assert len(reference) == 1 and len(reference[0]) == 90

    trials = []
    for pair in range(a.pairs):
        order = ["before", "after", "duckdb"]
        if pair % 2:
            order = ["duckdb", "after", "before"]
        trial = {"pair": pair, "load1": round(os.getloadavg()[0], 2)}
        for name in order:
            ms, rss, rows = measure(commands[name])
            trial[name] = {"ms": round(ms, 3), "rss_kib": rss, "match": rows == reference}
        print(json.dumps(trial), flush=True)
        trials.append(trial)

    def median(f):
        return round(statistics.median(map(f, trials)), 3)

    summary = {name: {"median_ms": median(lambda t: t[name]["ms"]),
                      "median_rss_kib": median(lambda t: t[name]["rss_kib"]),
                      "max_rss_kib": max(t[name]["rss_kib"] for t in trials),
                      "matches": sum(t[name]["match"] for t in trials)}
               for name in commands}
    summary["paired"] = {
        "median_after_minus_before_ms": median(lambda t: t["after"]["ms"] - t["before"]["ms"]),
        "median_after_over_before": median(lambda t: t["after"]["ms"] / t["before"]["ms"]),
        "pairs_after_faster": sum(t["after"]["ms"] < t["before"]["ms"] for t in trials),
        "pairs": len(trials),
    }
    print(json.dumps(summary))


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--duckdb", default="duckdb")
    sub = p.add_subparsers(dest="verb", required=True)
    f = sub.add_parser("fixture")
    f.add_argument("out")
    r = sub.add_parser("run")
    r.add_argument("data")
    r.add_argument("before")
    r.add_argument("after")
    r.add_argument("--full", action="store_true")
    r.add_argument("--pairs", type=int, default=15)
    a = p.parse_args()
    if a.verb == "fixture":
        fixture(a.out, a.duckdb)
    else:
        run(a)


if __name__ == "__main__":
    main()
