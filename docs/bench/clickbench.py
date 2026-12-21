"""Run from a scratch directory with hits.parquet, queries.sql and both CLIs on PATH."""
import csv
import json
import math
import os
import re
import subprocess
import time
from pathlib import Path

# Compare the two CSV files from the fastest measured trials. Keep tied
# permutations visible, since the SQL may specify only a partial order.


def rows(path):
    with open(path, newline="") as stream:
        data = csv.reader(stream)
        next(data, None)
        return [[re.sub(r"^(\d{4}-\d\d-\d\d)T(?=\d\d:)", r"\1 ", v)
                 for v in row] for row in data]


def same_cell(a, b):
    if a == b:
        return True
    if any(c in a + b for c in ".eE"):
        try:
            return math.isclose(float(a), float(b), rel_tol=1e-12)
        except ValueError:
            pass
    return False


def same_rows(left, right):
    return len(left) == len(right) and all(
        len(a) == len(b) and all(map(same_cell, a, b)) for a, b in zip(left, right)
    )


def compare(left, right):
    if same_rows(left, right):
        return "match"
    if same_rows(sorted(left), sorted(right)):
        return "order differs"
    return "rows differ"


queries = Path("queries.sql").read_text().splitlines()
assert len(queries) == 43
setup = ("SET threads=8; SET memory_limit='2GiB'; "
         "CREATE VIEW raw_hits AS SELECT * FROM 'hits.parquet'; ")
view = ("WITH hits AS (SELECT * EXCLUDE(EventDate, EventTime), "
        "DATE '1970-01-01' + CAST(EventDate AS INTEGER) AS EventDate, "
        "{} AS EventTime FROM raw_hits) ")
for number, sql in enumerate(queries, 1):
    answers = {}
    for engine, command in [
        ("B", ["burrmill", "q", view.format("to_timestamp_seconds(EventTime)") + sql,
               "raw_hits=hits.parquet", "--threads", "8",
               "--memory", "2147483648", "--format", "csv"]),
        ("D", ["duckdb", "-no-agent", "-csv", "-c", setup +
               view.format("make_timestamp(EventTime * 1000000)") + sql]),
    ]:
        best = math.inf
        for trial in range(6):
            load = os.getloadavg()[0]
            start = time.perf_counter()
            result = subprocess.run(command, capture_output=True)
            seconds = time.perf_counter() - start
            Path(f"{number}-{engine}-{trial}.csv").write_bytes(result.stdout)
            print(json.dumps(dict(q=number, engine=engine, trial=trial,
                                  seconds=seconds, load=load, code=result.returncode,
                                  error=result.stderr.decode(errors="replace"))), flush=True)
            if result.returncode:
                answers.pop(engine, None)
                break
            if trial and seconds < best:
                answers[engine] = rows(f"{number}-{engine}-{trial}.csv")
                best = seconds
    verdict = compare(answers["B"], answers["D"]) if len(answers) == 2 else "error"
    print(json.dumps(dict(q=number, comparison=verdict)), flush=True)
