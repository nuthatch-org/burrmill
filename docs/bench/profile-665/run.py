#!/usr/bin/env python3
"""Run every TPC-H or ClickBench query, one process each, in one mode.

    python3 -I run.py {tpch|clickbench} {time|cpu|dhat|duckdb} OUTDIR

Environment: BURRMILL (binary), TPCH (SF10 directory, one subdirectory per table), HITS
(hits.parquet), QUERIES (ClickBench queries.sql, one per line), SAMPLER (sampler.so, mode cpu),
DUCKDB (CLI, mode duckdb), ONLY (optional query numbers, comma-separated). Mode dhat needs BURRMILL built with dhat.patch. Writes
OUTDIR/<suite>-<mode>.jsonl and, per query, the samples or the dhat profile.
"""
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

THREADS = 8
MEMORY = 32 << 30  # ClickBench Q33-Q35 are refused at 8 GiB
REPO = Path(__file__).resolve().parents[3]
VIEW = ("WITH hits AS (SELECT * EXCLUDE(EventDate, EventTime), "
        "DATE '1970-01-01' + CAST(EventDate AS INTEGER) AS EventDate, "
        "{} AS EventTime FROM raw_hits) ")
TABLES = "customer lineitem nation orders part partsupp region supplier".split()


def queries(suite):
    if suite == "tpch":
        for n in range(1, 23):
            yield n, (REPO / f"crates/burrmill-bench/tpch/q{n}.sql").read_text().strip().rstrip(";")
    else:
        lines = Path(os.environ["QUERIES"]).read_text().splitlines()
        assert len(lines) == 43
        yield from enumerate((q.rstrip(";") for q in lines), 1)


def command(suite, mode, sql):
    if mode == "duckdb":
        setup = f"SET threads={THREADS}; SET memory_limit='32GiB'; "
        if suite == "tpch":
            root = os.environ["TPCH"]
            setup += "".join(f"CREATE VIEW {t} AS SELECT * FROM '{root}/{t}/*.parquet'; "
                             for t in TABLES)
        else:
            setup += f"CREATE VIEW raw_hits AS SELECT * FROM '{os.environ['HITS']}'; "
            sql = VIEW.format("make_timestamp(EventTime * 1000000)") + sql
        return [os.environ["DUCKDB"], "-no-agent", "-csv", "-c", setup + sql]
    if suite == "tpch":
        path = os.environ["TPCH"]
    else:
        path = "raw_hits=" + os.environ["HITS"]
        # Burrmill has no STRLEN (Q28, Q29); OCTET_LENGTH is the same byte count.
        sql = VIEW.format("to_timestamp_seconds(EventTime)") + sql.replace("STRLEN(", "OCTET_LENGTH(")
    return [os.environ["BURRMILL"], "q", sql, path, "--threads", str(THREADS),
            "--memory", str(MEMORY)]


def main(suite, mode, out):
    out = Path(out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    with open(out / f"{suite}-{mode}.jsonl", "w") as log:
        only = {int(n) for n in os.environ.get("ONLY", "").split(",") if n}
        for n, sql in queries(suite):
            if only and n not in only:
                continue
            env = dict(os.environ)
            stem = out / f"{suite}-q{n}"
            if mode == "cpu":
                env["LD_PRELOAD"] = os.environ["SAMPLER"]
                env["SAMPLER_OUT"] = f"{stem}.samples"
            if mode == "dhat":
                env["DHAT_OUT"] = f"{stem}.dhat.json"
            with tempfile.TemporaryFile() as errors:
                load = os.getloadavg()[0]
                start = time.monotonic()
                child = subprocess.Popen(command(suite, mode, sql), env=env,
                                         stdout=subprocess.DEVNULL, stderr=errors)
                _, status, usage = os.wait4(child.pid, 0)
                wall = time.monotonic() - start
                child.returncode = os.waitstatus_to_exitcode(status)
                errors.seek(0)
                message = errors.read().decode(errors="replace")[-600:]
            record = dict(q=n, code=child.returncode, wall=round(wall, 3),
                          user=round(usage.ru_utime, 3), sys=round(usage.ru_stime, 3),
                          rss_kib=usage.ru_maxrss, load=load,
                          error=message if child.returncode else "")
            print(json.dumps(record), file=log, flush=True)


if __name__ == "__main__":
    main(*sys.argv[1:])
