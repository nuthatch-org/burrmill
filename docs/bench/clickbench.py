"""Run from a scratch directory with hits.parquet, queries.sql and both CLIs on PATH."""
import json
import os
import subprocess
import time
from pathlib import Path

queries = Path("queries.sql").read_text().splitlines()
assert len(queries) == 43
setup = ("SET threads=8; SET memory_limit='2GiB'; "
         "CREATE VIEW hits AS SELECT * FROM 'hits.parquet'; ")
for number, sql in enumerate(queries, 1):
    for engine, command in [
        ("B", ["burrmill", "q", sql, "hits=hits.parquet", "--threads", "8",
               "--memory", "2147483648", "--format", "csv"]),
        ("D", ["duckdb", "-no-agent", "-csv", "-c", setup + sql]),
    ]:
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
                break
