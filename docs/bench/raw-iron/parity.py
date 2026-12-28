#!/usr/bin/env python3
"""Q1 and Q6 of a burrmill binary against DuckDB: TPC-H directories, hostile tables, damaged files.

parity.py --duckdb BIN --burrmill BIN [--tpch DIR ...]

A refusal (non-zero exit with a message) is counted apart from a wrong answer. Exits 1 on a wrong
answer, a panic or a crash.
"""
import argparse, glob, math, os, random, subprocess, sys, tempfile
from bench import Q, rows

FLAGS = "(['A','N','R'])[1 + (i % 3)::int]"
BASE = dict(q="(1 + i % 50)::decimal(15,2)", p="(900 + i * 7 % 100000 / 100)::decimal(15,2)",
            d="(i % 11 / 100)::decimal(15,2)", t="(i % 9 / 100)::decimal(15,2)",
            f=FLAGS, s="(['F','O'])[1 + (i % 2)::int]",
            sd="date '1992-01-01' + (i % 2500)::int")
NAMES = dict(q="l_quantity", p="l_extendedprice", d="l_discount", t="l_tax", f="l_returnflag",
             s="l_linestatus", sd="l_shipdate")


def null_every(expr, n):
    return f"case when i % {n} = 0 then null else {expr} end"


CASES = {
    "empty": (0, {}),
    "one-row": (1, dict(sd="date '1994-06-01'", d="0.06::decimal(15,2)")),
    "plain": (20000, {}),
    "nulls": (20000, {k: null_every(v, 3 + n) for n, (k, v) in enumerate(BASE.items())}),
    "all-null": (5000, {k: f"case when false then {v} end" for k, v in BASE.items()}),
    "skewed": (50000, dict(f="case when i % 1000 = 0 then 'R' else 'A' end", s="'F'")),
    "high-cardinality": (50000, dict(f="'g' || i::varchar")),
    "long-keys": (5000, dict(f="repeat('x', 40) || (i % 7)::varchar")),
    "decimal-limits": (4000, dict(
        p="(case when i % 2 = 0 then 9999999999999.99 else -9999999999999.99 end)::decimal(15,2)",
        d="0.06::decimal(15,2)", sd="date '1994-06-01'")),
    "int64-limits": (100, dict(q="9223372036854775807::bigint", sd="date '1994-06-01'")),
    "int64-min": (100, dict(q="(-9223372036854775807 - 1)::bigint", sd="date '1994-06-01'")),
    "float-nan-inf": (3000, dict(
        p="case i % 3 when 0 then 'nan'::double when 1 then 'inf'::double else 2.0 end",
        q="(i % 30)::double", d="0.0625::double", t="0.0::double")),
}


def run(cmd):
    return subprocess.run(cmd, capture_output=True, text=True, timeout=600)


def last_bits(got, ref):
    """True if the answers differ only in avg cells, by at most 2 ulp of the DOUBLE."""
    g, r = rows(got), rows(ref)
    names = got.splitlines()[0].split(",")
    return len(g) == len(r) and all(
        len(x) == len(y) and all(
            a == b or (names[i].startswith("avg(") and a != "" and b != ""
                       and abs(float(a) - float(b)) <= 2 * math.ulp(float(b)))
            for i, (a, b) in enumerate(zip(x, y)))
        for x, y in zip(g, r))


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--duckdb", required=True)
    a.add_argument("--burrmill", required=True)
    a.add_argument("--tpch", nargs="*", default=[])
    a = a.parse_args()
    same, refused, wrong, ulps = 0, [], [], []

    def compare(name, table):
        nonlocal same
        for q, sql in Q.items():
            ref = run([a.duckdb, "-csv", "-nullvalue", "", "-c",
                       sql.replace("from lineitem", f"from read_parquet('{table}')")])
            if ref.returncode and "Overflow" in ref.stderr:
                # DuckDB's DECIMAL(18) product overflows; the reference is the same query widened.
                wide = (f"(select * replace (l_extendedprice::decimal(38,2) as l_extendedprice) "
                        f"from read_parquet('{table}'))")
                ref = run([a.duckdb, "-csv", "-nullvalue", "", "-c",
                           sql.replace("from lineitem", f"from {wide}")])
            for n in ("1", "8"):
                got = run([a.burrmill, "q", sql, f"lineitem={os.path.dirname(table)}",
                           "--format", "csv", "--threads", n])
                label = f"{name} {q} {n}t"
                if got.returncode < 0 or "panicked" in got.stderr:
                    wrong.append(f"{label}: crash {got.returncode} {got.stderr[:300]}")
                elif got.returncode:
                    refused.append(f"{label}: {got.stderr.strip()[:200]}")
                elif ref.returncode == 0 and rows(got.stdout) == rows(ref.stdout):
                    same += 1
                elif ref.returncode == 0 and last_bits(got.stdout, ref.stdout):
                    ulps.append(label)
                else:
                    wrong.append(f"{label}: {got.stdout[:300]!r} != {ref.stdout[:300]!r} "
                                 f"{ref.stderr[:200]}")

    for d in a.tpch:
        files = glob.glob(os.path.join(d, "**", "*.parquet"), recursive=True)
        compare(os.path.basename(d), os.path.join(os.path.dirname(files[0]), "*.parquet"))
    with tempfile.TemporaryDirectory() as tmp:
        for name, (count, over) in CASES.items():
            cols = ", ".join(f"{e} as {NAMES[k]}" for k, e in {**BASE, **over}.items())
            os.mkdir(f"{tmp}/{name}")
            made = run([a.duckdb, "-c", f"copy (select {cols} from range({count}) r(i)) to "
                        f"'{tmp}/{name}/t.parquet' (compression snappy, row_group_size 2048)"])
            if made.returncode:
                sys.exit(f"{name}: {made.stderr}")
            compare(name, f"{tmp}/{name}/*.parquet")

        with open(f"{tmp}/plain/t.parquet", "rb") as f:
            good = f.read()
        rng = random.Random(20261225)
        damaged = [good[:n] for n in (0, 4, 8, 100, len(good) // 2, len(good) - 8, len(good) - 1)]
        for _ in range(300):
            b = bytearray(good)
            # Every other case aims at the footer, where the lengths and offsets are.
            at = rng.randrange(len(b) - 2000, len(b)) if len(damaged) % 2 else rng.randrange(len(b))
            b[at] ^= 1 << rng.randrange(8)
            damaged.append(bytes(b))
        os.mkdir(f"{tmp}/damaged")
        answered = errors = 0
        for i, b in enumerate(damaged):
            with open(f"{tmp}/damaged/t.parquet", "wb") as f:
                f.write(b)
            for q, sql in Q.items():
                got = run([a.burrmill, "q", sql, f"lineitem={tmp}/damaged", "--threads", "8"])
                if got.returncode < 0 or got.returncode == 101 or "panicked" in got.stderr:
                    wrong.append(f"damaged {i} {q}: {got.returncode} {got.stderr[:300]}")
                elif got.returncode:
                    errors += 1
                else:
                    answered += 1

    print(f"same as DuckDB: {same}\nrefused: {len(refused)}")
    print("\n".join("  " + r for r in refused))
    print(f"avg(DECIMAL) off DuckDB by 1-2 ulp: {len(ulps)} ({', '.join(ulps)})")
    print(f"damaged files: {len(damaged)}, runs with a clean error {errors}, "
          f"with an answer (not checked) {answered}")
    print(f"wrong, panicked or crashed: {len(wrong)}")
    print("\n".join("  " + w for w in wrong))
    sys.exit(1 if wrong else 0)


if __name__ == "__main__":
    main()
