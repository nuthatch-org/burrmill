#!/usr/bin/env python3
"""Parquet scan receipts: Burrmill against a pinned DuckDB CLI.

Writes one JSON receipt and one Markdown table per scan under docs/bench/parquet-scan-receipts/.
A row mismatch exits 1 and writes no receipt. Linux x86-64 is the machine the numbers are for;
the script also runs where the pinned CLI exists.

    docs/bench/parquet-scan-receipts.py
    docs/bench/parquet-scan-receipts.py --test
    DUCKDB=/path/to/duckdb BURRMILL=/path/to/burrmill docs/bench/parquet-scan-receipts.py
"""

import argparse
import hashlib
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PINNED = "v2.0.1"
ARCHIVE_SHA256 = "b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca"
RUNS = 5
THREADS = 8

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "docs" / "bench" / "parquet-scan-receipts"

# Committed fixtures. A scan that needs a column the file does not have is not listed.
SCANS = [
    {
        "id": "corpus-transfer-count",
        "kind": "full scan",
        "files": [
            "corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000000.parquet",
            "corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000001.parquet",
            "corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000002.parquet",
        ],
        "table": "transfer",
        "sql": "SELECT COUNT(*) AS n FROM transfer",
    },
    {
        "id": "corpus-transfer-range",
        "kind": "range predicate",
        "files": [
            "corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000000.parquet",
            "corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000001.parquet",
            "corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000002.parquet",
        ],
        "table": "transfer",
        "sql": "SELECT COUNT(*) AS n FROM transfer WHERE block_number >= 100 AND block_number < 200",
    },
    {
        "id": "corpus-transfer-equality",
        "kind": "equality predicate",
        "files": [
            "corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000000.parquet",
        ],
        "table": "transfer",
        "sql": "SELECT COUNT(*) AS n FROM transfer WHERE who = '0x0000000000000000000000000000000000000001'",
    },
    {
        "id": "corpus-transfer-empty",
        "kind": "predicate a zone map can skip",
        "files": [
            "corpus/receipts/segments/transfer-0000000000000000000000000000000000000000000000000000000000000000.parquet",
        ],
        "table": "transfer",
        "sql": "SELECT COUNT(*) AS n FROM transfer WHERE block_number >= 1000",
    },
    {
        "id": "frozen-dialect-label-count",
        "kind": "full scan",
        "files": [
            "crates/burrmill/tests/frozen/dialect/segments/label-0000000000000000000000000000000000000000000000000000000000000002.parquet",
        ],
        "table": "label",
        "sql": "SELECT COUNT(*) AS n FROM label",
    },
    {
        "id": "frozen-dialect-transfer-count",
        "kind": "full scan",
        "files": [
            "crates/burrmill/tests/frozen/dialect/segments/transfer-0000000000000000000000000000000000000000000000000000000000000001.parquet",
        ],
        "table": "transfer",
        "sql": "SELECT COUNT(*) AS n FROM transfer",
    },
    {
        "id": "frozen-dialect-wide-count",
        "kind": "full scan",
        "files": [
            "crates/burrmill/tests/frozen/dialect/segments/wide-0000000000000000000000000000000000000000000000000000000000000003.parquet",
        ],
        "table": "wide",
        "sql": "SELECT COUNT(*) AS n FROM wide",
    },
    {
        "id": "frozen-fuzz-ev-count",
        "kind": "full scan",
        "files": [
            "crates/burrmill/tests/frozen/fuzz/ev-0000000000000000000000000000000000000000000000000000000000000001.parquet",
        ],
        "table": "ev",
        "sql": "SELECT COUNT(*) AS n FROM ev",
    },
    {
        "id": "frozen-fuzz-lbl-equality",
        "kind": "equality predicate",
        "files": [
            "crates/burrmill/tests/frozen/fuzz/lbl-0000000000000000000000000000000000000000000000000000000000000001.parquet",
        ],
        "table": "lbl",
        "sql": "SELECT COUNT(*) AS n FROM lbl WHERE weight = 0",
    },
]


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run(cmd, env=None, check=True):
    merged = os.environ.copy()
    if env:
        merged.update(env)
    return subprocess.run(cmd, env=merged, check=check, capture_output=True)


def duckdb_version(bin_path):
    out = run([bin_path, "-no-agent", "--version"])
    line = out.stdout.decode().strip()
    first = line.split()[0] if line else ""
    if first != PINNED:
        raise SystemExit(
            f"refusing {bin_path}: it reports {line!r}, and this comparison runs only DuckDB {PINNED}"
        )
    return line


def rows_of(text):
    return [line for line in text.splitlines() if line.strip()]


def stage_table(scan, dest):
    """Copy the named files into one directory. `NAME=dir` is one table of every file in it,
    and repeating the name is a second table."""
    dest.mkdir(parents=True)
    for rel in scan["files"]:
        src = ROOT / rel
        shutil.copy2(src, dest / src.name)
    return f"{scan['table']}={dest}"


def burrmill_once(bin_path, scan, dest):
    cmd = [
        str(bin_path),
        "q",
        scan["sql"],
        "--format",
        "csv",
        "--deterministic",
        "--threads",
        str(THREADS),
        stage_table(scan, dest),
    ]
    out = run(cmd)
    err = out.stderr.decode()
    if err.strip():
        raise SystemExit(f"burrmill on {scan['id']}: {err.strip()}")
    return rows_of(out.stdout.decode()), cmd


def duckdb_rows(bin_path, scan):
    reads = ", ".join(repr(str(ROOT / path)) for path in scan["files"])
    sql = scan["sql"].replace(
        f"FROM {scan['table']}",
        f"FROM read_parquet([{reads}])",
        1,
    )
    script = f"SET threads = {THREADS};\n.mode csv\n.headers on\n{sql};\n"
    with tempfile.TemporaryDirectory() as tmp:
        script_path = Path(tmp) / "script.sql"
        script_path.write_text(script)
        out = run([bin_path, "-no-agent", "-bail", "-init", "/dev/null", "-f", str(script_path)])
    err = out.stderr.decode()
    if "Error" in err:
        raise SystemExit(f"duckdb on {scan['id']}: {err.strip()}")
    return rows_of(out.stdout.decode())


def median_ms(samples):
    ordered = sorted(samples)
    return ordered[len(ordered) // 2]


def duck_script(scan):
    reads = ", ".join(repr(str(ROOT / path)) for path in scan["files"])
    sql = scan["sql"].replace(
        f"FROM {scan['table']}",
        f"FROM read_parquet([{reads}])",
        1,
    )
    return f"SET threads = {THREADS};\n.mode trash\n{sql};\n"


def time_duckdb(bin_path, scan):
    """Wall time of a fresh CLI, spawn to exit. `.timer` rounds these files to 0 ms."""
    script = duck_script(scan)
    samples = []
    with tempfile.TemporaryDirectory() as tmp:
        script_path = Path(tmp) / "script.sql"
        script_path.write_text(script)
        cmd = [str(bin_path), "-no-agent", "-bail", "-init", "/dev/null", "-f", str(script_path)]
        for _ in range(RUNS):
            start = time.perf_counter()
            run(cmd)
            samples.append((time.perf_counter() - start) * 1000.0)
    return samples


def peak_rss_mib(bin_path, args):
    """Peak RSS of one run, from wait4. Linux reports KiB; macOS reports bytes."""
    script = r"""
import ctypes, ctypes.util, os, sys
libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
class T(ctypes.Structure):
    _fields_ = [("tv_sec", ctypes.c_long), ("tv_usec", ctypes.c_long)]
class R(ctypes.Structure):
    _fields_ = [
        ("ru_utime", T), ("ru_stime", T),
        ("ru_maxrss", ctypes.c_long),
        ("ru_ixrss", ctypes.c_long), ("ru_idrss", ctypes.c_long),
        ("ru_isrss", ctypes.c_long), ("ru_minflt", ctypes.c_long),
        ("ru_majflt", ctypes.c_long), ("ru_nswap", ctypes.c_long),
        ("ru_inblock", ctypes.c_long), ("ru_oublock", ctypes.c_long),
        ("ru_msgsnd", ctypes.c_long), ("ru_msgrcv", ctypes.c_long),
        ("ru_nsignals", ctypes.c_long), ("ru_nvcsw", ctypes.c_long),
        ("ru_nivcsw", ctypes.c_long),
    ]
pid = os.fork()
if pid == 0:
    os.execv(sys.argv[1], sys.argv[1:])
ru = R()
status = ctypes.c_int()
if libc.wait4(pid, ctypes.byref(status), 0, ctypes.byref(ru)) < 0:
    raise SystemExit("wait4 failed")
code = os.waitstatus_to_exitcode(status.value)
if code != 0:
    raise SystemExit(code)
kb = ru.ru_maxrss if sys.platform != "darwin" else ru.ru_maxrss // 1024
print(kb >> 10)
"""
    out = subprocess.run(
        [sys.executable, "-c", script, bin_path, *args],
        check=True,
        capture_output=True,
        text=True,
    )
    lines = [line for line in out.stdout.splitlines() if line.strip().isdigit()]
    if not lines:
        raise SystemExit(f"no peak RSS from {bin_path}")
    return int(lines[-1])


def receipt(scan, burrmill_bin, duck_bin, duck_line, burr_samples, duck_samples, burr_rss, duck_rss):
    head = subprocess.run(
        ["git", "-C", str(ROOT), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    files = []
    for rel in scan["files"]:
        path = ROOT / rel
        files.append({"path": rel, "bytes": path.stat().st_size, "sha256": sha256_file(path)})
    return {
        "scan": scan["id"],
        "kind": scan["kind"],
        "commit": head,
        "machine": {
            "system": platform.system(),
            "machine": platform.machine(),
        },
        "threads": THREADS,
        "runs": RUNS,
        "statement": scan["sql"],
        "files": files,
        "burrmill": {
            "binary": str(burrmill_bin),
            "binary_bytes": burrmill_bin.stat().st_size,
            "peak_rss_mib": burr_rss,
            "latency_ms": burr_samples,
            "median_latency_ms": median_ms(burr_samples),
        },
        "duckdb": {
            "version": duck_line,
            "pinned": PINNED,
            "archive_sha256": ARCHIVE_SHA256,
            "binary": str(duck_bin),
            "binary_bytes": duck_bin.stat().st_size,
            "peak_rss_mib": duck_rss,
            "latency_ms": duck_samples,
            "median_latency_ms": median_ms(duck_samples),
        },
    }


def write_markdown(doc):
    b = doc["burrmill"]
    d = doc["duckdb"]
    lines = [
        f"# {doc['scan']}",
        "",
        f"Kind: {doc['kind']}. Commit `{doc['commit']}`. "
        f"{doc['machine']['system']} {doc['machine']['machine']}, {doc['threads']} threads, "
        f"median of {doc['runs']}. DuckDB {d['version']}.",
        "",
        "Losses are published too. A larger binary, a higher peak RSS or a slower median is written here.",
        "",
        "| | binary bytes | peak RSS MiB | median latency ms |",
        "|---|---:|---:|---:|",
        f"| burrmill | {b['binary_bytes']} | {b['peak_rss_mib']} | {b['median_latency_ms']:.3f} |",
        f"| duckdb | {d['binary_bytes']} | {d['peak_rss_mib']} | {d['median_latency_ms']:.3f} |",
        "",
        f"Statement: `{doc['statement']}`",
        "",
        "Files:",
        "",
    ]
    for f in doc["files"]:
        lines.append(f"- `{f['path']}` ({f['bytes']} bytes, sha256 `{f['sha256']}`)")
    lines.append("")
    lines.append("Samples, milliseconds, in run order:")
    lines.append("")
    lines.append(f"- burrmill: {', '.join(f'{x:.3f}' for x in b['latency_ms'])}")
    lines.append(f"- duckdb: {', '.join(f'{x:.3f}' for x in d['latency_ms'])}")
    lines.append("")
    return "\n".join(lines)


def compare(burrmill_bin, duck_bin):
    duck_line = duckdb_version(duck_bin)
    OUT.mkdir(parents=True, exist_ok=True)
    written = []
    for scan in SCANS:
        for rel in scan["files"]:
            if not (ROOT / rel).is_file():
                raise SystemExit(f"missing fixture {rel}")
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "t"
            got, cmd = burrmill_once(burrmill_bin, scan, dest)
            want = duckdb_rows(duck_bin, scan)
            if got != want:
                raise SystemExit(
                    f"{scan['id']}: answers differ\nburrmill: {got}\nduckdb: {want}"
                )
            # Peak RSS of the same argv, while the staged files are still there.
            burr_rss = peak_rss_mib(cmd[0], cmd[1:])
            burr_samples = []
            for _ in range(RUNS):
                start = time.perf_counter()
                run(cmd)
                burr_samples.append((time.perf_counter() - start) * 1000.0)
        duck_samples = time_duckdb(duck_bin, scan)
        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "once.sql"
            script.write_text(duck_script(scan))
            duck_rss = peak_rss_mib(
                str(duck_bin),
                ["-no-agent", "-bail", "-init", "/dev/null", "-f", str(script)],
            )
            doc = receipt(
                scan, burrmill_bin, duck_bin, duck_line,
                burr_samples, duck_samples, burr_rss, duck_rss,
            )
            json_path = OUT / f"{scan['id']}.json"
            md_path = OUT / f"{scan['id']}.md"
            json_path.write_text(json.dumps(doc, indent=2) + "\n")
            md_path.write_text(write_markdown(doc))
            written.append(json_path.relative_to(ROOT).as_posix())
            written.append(md_path.relative_to(ROOT).as_posix())
            print(
                f"{scan['id']}: same answer; burrmill median {doc['burrmill']['median_latency_ms']:.3f} ms, "
                f"duckdb {doc['duckdb']['median_latency_ms']:.3f} ms"
            )
    return written


def self_test():
    assert median_ms([3.0, 1.0, 2.0, 9.0, 4.0]) == 3.0
    assert median_ms([1.0]) == 1.0
    assert rows_of("n\n1\n\n") == ["n", "1"]
    ids = [s["id"] for s in SCANS]
    assert len(ids) == len(set(ids))
    kinds = {s["kind"] for s in SCANS}
    assert {"full scan", "range predicate", "equality predicate", "predicate a zone map can skip"} <= kinds
    for scan in SCANS:
        assert "FROM " + scan["table"] in scan["sql"]
        for rel in scan["files"]:
            path = ROOT / rel
            assert path.is_file(), rel
            assert path.suffix == ".parquet"
            assert sha256_file(path) and len(sha256_file(path)) == 64
    page = (ROOT / "docs" / "bench" / "parquet-scan-receipts.md").read_text()
    for scan in SCANS:
        assert scan["id"] in page, scan["id"]
    for scan in SCANS:
        for rel in scan["files"]:
            assert rel in page, rel
    assert "Losses are published" in page or "A loss is published" in page
    assert "b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca" in page
    print("parquet-scan-receipts.py: tests passed")


def find_burrmill():
    named = os.environ.get("BURRMILL")
    if named:
        return Path(named)
    for candidate in (
        ROOT / "target" / "release" / "burrmill",
        ROOT / "target" / "release-dev" / "burrmill",
    ):
        if candidate.is_file():
            return candidate
    built = shutil.which("burrmill")
    if built:
        return Path(built)
    raise SystemExit("set BURRMILL, or build with: cargo build --locked --release -p burrmill-cli")


def find_duckdb():
    named = os.environ.get("DUCKDB")
    if named:
        return Path(named)
    fetched = ROOT / "target" / "duckdb-2.0.1" / "duckdb"
    if fetched.is_file():
        return fetched
    raise SystemExit(
        "set DUCKDB to a v2.0.1 CLI, or run docs/bench/nuthatch.sh once so it fetches one"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--test", action="store_true", help="check fixtures and the median, write nothing")
    args = parser.parse_args()
    if args.test:
        self_test()
        return
    burrmill_bin = find_burrmill()
    duck_bin = find_duckdb()
    if not burrmill_bin.is_file():
        raise SystemExit(f"no burrmill binary at {burrmill_bin}")
    if not duck_bin.is_file():
        raise SystemExit(f"no duckdb binary at {duck_bin}")
    written = compare(burrmill_bin, duck_bin)
    print(f"wrote {len(written)} receipt files under {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
