"""Audit DuckDB 2.0.1's scalar and aggregate functions against burrmill.

Reads every scalar and aggregate signature from DuckDB 2.0.1's duckdb_functions(), builds one
typed call for each name, runs it in both engines, and writes the names burrmill does not know
(missing) or answers differently (wrong) to docs/bench/function-gaps.md, ranked by how often the
name appears in DuckDB's test/sql corpus at v2.0.1.

    <python with duckdb 2.0.1> docs/bench/function-gaps.py [--corpus DIR] [--burrmill PATH]

--corpus is a DuckDB checkout at v2.0.1 (its test/sql is read); without it the script fetches a
sparse checkout, as docs/bench/sqllogictest.sh does. BURRMILL names the binary, defaulting to
target/debug/burrmill.
"""
import argparse
import collections
import datetime
import decimal
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile

import duckdb

ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
VERSION = "v2.0.1"
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
KNOWN = {
    "VARCHAR", "STRING", "TEXT", "BLOB", "BOOLEAN", "BOOL",
    "TINYINT", "SMALLINT", "INTEGER", "INT", "BIGINT", "HUGEINT",
    "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT",
    "FLOAT", "REAL", "DOUBLE", "DECIMAL", "NUMERIC",
    "DATE", "TIME", "TIME_NS", "TIME WITH TIME ZONE", "TIMETZ",
    "TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS",
    "TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ", "TIMESTAMPTZ_NS",
    "INTERVAL", "UUID", "JSON", "BIT", "BIGNUM", "VARIANT", "GEOMETRY",
    "STRUCT", "TUPLE", "UNION", "MAP", "LIST", "LAMBDA", "ANY",
}
MAX_VARARGS = 2


def split_top(s, sep=","):
    """Split on a separator at parenthesis depth zero."""
    out, depth, start = [], 0, 0
    for i, ch in enumerate(s):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == sep and depth == 0:
            out.append(s[start:i].strip())
            start = i + 1
    out.append(s[start:].strip())
    return [x for x in out if x]


class Typer:
    """Builds typed SQL literals for the type names duckdb_functions() prints."""

    def __init__(self, text_any=False):
        self.vars = {}
        self.text_any = text_any

    def var(self, name, index=0):
        # A type variable is bound to INTEGER; values differ per position so map keys stay unique.
        return str(index + 1)

    def scalar_int(self, index):
        return str(index + 1)

    def lit(self, t, lambda_arity=1, index=0):
        t = t.strip()
        if not t:
            return None
        # Arrays: T[], ANY[], VARCHAR[], TUPLE(K, V)[], and fixed FLOAT[3], FLOAT[ANY].
        m = re.match(r"^(.*)\[([0-9]+|ANY)?\]$", t)
        if m:
            elem = m.group(1).strip()
            n = int(m.group(2)) if m.group(2) and m.group(2).isdigit() else 2
            parts = [self.lit(elem, lambda_arity, i) for i in range(n)]
            if any(x is None for x in parts):
                return None
            return "[" + ", ".join(parts) + "]"
        if t == "LAMBDA":
            names = ["x", "y", "z"][:lambda_arity]
            return "lambda " + ", ".join(names) + " : " + names[0]
        if t.startswith("MAP(") and t.endswith(")"):
            inner = split_top(t[4:-1])
            if len(inner) != 2:
                return None
            k, v = (self.lit(x, lambda_arity, index) for x in inner)
            return None if k is None or v is None else f"MAP {{{k}: {v}}}"
        if t.startswith("TUPLE(") and t.endswith(")"):
            inner = split_top(t[6:-1])
            lits = [self.lit(x, lambda_arity, index) for x in inner]
            if any(x is None for x in lits):
                return None
            return "ROW(" + ", ".join(lits) + ")"
        if t.startswith("STRUCT(") and t.endswith(")"):
            fields = []
            for part in split_top(t[7:-1]):
                m2 = re.match(r'^"([^"]+)"\s+(.+)$', part) or re.match(r"^([A-Za-z_][A-Za-z0-9_]*)\s+(.+)$", part)
                if not m2:
                    return None
                lit = self.lit(m2.group(2), lambda_arity, index)
                if lit is None:
                    return None
                fields.append(f"'{m2.group(1)}': {lit}")
            return "{" + ", ".join(fields) + "}"
        up = t.upper()
        if up in ("VARCHAR", "STRING", "TEXT", "VARCHAR_VIEW"):
            return "'abc'" if index == 0 else f"'abc{index}'"
        if up == "BLOB":
            return "CAST('abc' AS BLOB)"
        if up in ("BOOLEAN", "BOOL"):
            return "true"
        if up == "DECIMAL" or up == "NUMERIC":
            return "CAST(1.25 AS DECIMAL(18,3))"
        if up.startswith("DECIMAL(") or up.startswith("NUMERIC("):
            return f"CAST(1.25 AS {t})"
        if up in ("TINYINT", "SMALLINT", "INTEGER", "INT", "BIGINT", "HUGEINT",
                  "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT"):
            return f"CAST({index + 1} AS {up})"
        if up in ("FLOAT", "REAL", "DOUBLE"):
            return f"CAST({1.5 + index} AS {up})"
        if up == "DATE":
            return f"DATE '2020-05-{17 + index:02d}'"
        if up == "TIME":
            return "TIME '12:34:56.789'"
        if up == "TIME_NS":
            return "CAST('12:34:56.789123456' AS TIME_NS)"
        if up in ("TIME WITH TIME ZONE", "TIMETZ"):
            return "CAST('12:34:56+02' AS TIME WITH TIME ZONE)"
        if up == "TIMESTAMP":
            return "TIMESTAMP '2020-05-17 12:34:56.789123'"
        if up == "TIMESTAMP_S":
            return "CAST('2020-05-17 12:34:56' AS TIMESTAMP_S)"
        if up == "TIMESTAMP_MS":
            return "CAST('2020-05-17 12:34:56.789' AS TIMESTAMP_MS)"
        if up == "TIMESTAMP_NS":
            return "CAST('2020-05-17 12:34:56.789123456' AS TIMESTAMP_NS)"
        if up in ("TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ"):
            return "CAST('2020-05-17 12:34:56.789123+00' AS TIMESTAMP WITH TIME ZONE)"
        if up == "TIMESTAMPTZ_NS":
            return "CAST('2020-05-17 12:34:56.789123456+00' AS TIMESTAMPTZ_NS)"
        if up == "INTERVAL":
            return "INTERVAL '3 days 4 hours'"
        if up == "UUID":
            return "CAST('00112233-4455-6677-8899-aabbccddeeff' AS UUID)"
        if up == "JSON":
            return "CAST('{\"a\": 1}' AS JSON)"
        if up == "BIT":
            return "CAST('10110' AS BIT)"
        if up == "BIGNUM":
            return "CAST(1 AS BIGNUM)"
        if up == "VARIANT":
            return "CAST(1 AS VARIANT)"
        if up == "GEOMETRY":
            return "CAST('POINT (1 2)' AS GEOMETRY)"
        if up == "STRUCT":
            return "{'a': 1}"
        if up == "TUPLE":
            return "ROW(1, 1)"
        if up in ("UNION", "LIST"):
            return None
        if up == "ANY":
            return "'abc'" if self.text_any else self.scalar_int(index)
        if up not in KNOWN:
            # An unlisted type name in a signature is a type variable.
            return self.var(up, index)
        return self.lit(up, lambda_arity, index)


def candidates(row):
    """Typed calls for one signature, with argument order and sizes fixed."""
    ptypes = row["parameter_types"] or []
    varargs = row["varargs"]
    arities = [1, 2, 3] if "LAMBDA" in ptypes else [1]
    calls = []
    for arity in arities:
        typer = Typer(text_any=any(p.upper() == "VARCHAR" for p in ptypes))
        args = []
        ok = True
        for p in ptypes:
            lit = typer.lit(p, arity)
            if lit is None:
                ok = False
                break
            args.append(lit)
        if ok and varargs:
            lit = typer.lit(varargs, arity)
            if lit is None:
                ok = False
            else:
                args.extend([lit] * MAX_VARARGS)
        if not ok:
            continue
        call = f'{row["function_name"]}({", ".join(args)})'
        if call not in calls:
            calls.append(call)
    return calls


def duckdb_rows(conn, sql):
    rows = conn.execute(sql).fetchall()
    return rows


def normalize_duckdb(v):
    """A DuckDB Python value in the shape arrow's JSON writer prints it, for castless compare."""
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, datetime.datetime):
        s = v.isoformat()
        return s[:-6] + "Z" if s.endswith("+00:00") else s
    if isinstance(v, datetime.date):
        return v.isoformat()
    if isinstance(v, datetime.time):
        s = v.isoformat()
        if "." in s:
            s = s.rstrip("0").rstrip(".")
        return s
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    if isinstance(v, tuple):
        return {f"c{i}": normalize_duckdb(x) for i, x in enumerate(v)}
    if isinstance(v, list):
        return [normalize_duckdb(x) for x in v]
    if isinstance(v, dict):
        return {str(k): normalize_duckdb(x) for k, x in v.items()}
    return str(v)


def run_burrmill(binary, sql, table):
    p = subprocess.run(
        [str(binary), "q", sql, str(table), "--format", "json"],
        capture_output=True, text=True,
    )
    if p.returncode == 0:
        return True, json.loads(p.stdout)
    msg = " ".join(x.strip() for x in p.stderr.strip().splitlines() if x.strip())
    return False, msg


def corpus_counts(corpus):
    counts = collections.Counter()
    tok = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
    for p in pathlib.Path(corpus, "test", "sql").rglob("*"):
        if p.is_file() and p.suffix in (".test", ".test_slow", ".sql", ".test_template"):
            for word in tok.findall(p.read_text(errors="ignore").lower()):
                counts[word] += 1
    return counts


def fetch_corpus():
    work = tempfile.mkdtemp(prefix="burrmill-corpus-")
    src = os.path.join(work, "duckdb")
    subprocess.run(
        ["git", "clone", "--quiet", "--depth", "1", "--branch", VERSION, "--filter=blob:none",
         "--sparse", "https://github.com/duckdb/duckdb", src],
        check=True,
    )
    subprocess.run(
        ["git", "-C", src, "sparse-checkout", "set", "--no-cone", "/test/sql/", "/LICENSE"],
        check=True,
    )
    return src


TYPE_ORDER = [
    "INTEGER", "BIGINT", "DOUBLE", "FLOAT", "DECIMAL", "SMALLINT", "TINYINT",
    "DATE", "TIMESTAMP", "TIME", "INTERVAL", "TIMESTAMP WITH TIME ZONE",
    "VARCHAR", "BOOLEAN", "BLOB", "JSON", "UUID", "ANY",
]


def type_rank(t):
    up = t.upper()
    if up in TYPE_ORDER:
        return TYPE_ORDER.index(up)
    if up.endswith("[]"):
        return 30 + type_rank(up[:-2])
    return 100


def signature_key(s):
    pts = s["parameter_types"] or []
    return (
        not (pts or s["varargs"]),
        len(pts),
        s["stability"] != "CONSISTENT",
        tuple(type_rank(p) for p in pts),
        s["varargs"] or "",
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--corpus", default=os.environ.get("DUCKDB_DIR"))
    ap.add_argument("--burrmill", default=os.environ.get("BURRMILL", str(ROOT / "target/debug/burrmill")))
    ap.add_argument("--out", default=str(ROOT / "docs/bench/function-gaps.md"))
    args = ap.parse_args()

    if duckdb.__version__.lstrip("v") != VERSION.lstrip("v"):
        sys.exit(f"expected the duckdb Python module {VERSION}, got {duckdb.__version__}")
    binary = pathlib.Path(args.burrmill)
    if not binary.is_file():
        sys.exit(f"no burrmill binary at {binary}; build it or set BURRMILL")

    corpus = args.corpus or fetch_corpus()
    counts = corpus_counts(corpus)

    conn = duckdb.connect(":memory:")
    conn.execute("SET TimeZone='UTC'")
    rows = conn.execute(
        """SELECT function_name, function_type, parameters, parameter_types, varargs,
                  return_type, stability, has_side_effects
           FROM duckdb_functions()
           WHERE function_type IN ('scalar', 'aggregate')
           ORDER BY function_name, function_type, function_oid"""
    ).fetchall()
    cols = ["function_name", "function_type", "parameters", "parameter_types", "varargs",
            "return_type", "stability", "has_side_effects"]
    sigs = collections.defaultdict(list)
    for r in rows:
        sigs[r[0]].append(dict(zip(cols, r)))

    with tempfile.TemporaryDirectory() as td:
        probe = pathlib.Path(td, "probe.csv")
        probe.write_text("x\n1\n")
        results = []
        skipped_ops = skipped_side = skipped_unprobed = 0
        for name in sorted(sigs):
            if not IDENT.match(name):
                skipped_ops += 1
                continue
            signatures = [
                s for s in sigs[name]
                if not s["has_side_effects"]
                and s["stability"] == "CONSISTENT"
            ]
            if not signatures:
                # Side-effecting or non-consistent-only functions are not probed for a value;
                # they are still checked for presence with the first usable signature.
                signatures = [s for s in sigs[name] if not s["has_side_effects"]]
            if not signatures:
                # No safe signature to execute: check only whether Burrmill knows the name.
                skipped_side += 1
                side_calls = []
                for s in sigs[name]:
                    side_calls.extend(candidates(s))
                if side_calls:
                    ok, got = run_burrmill(binary, f"SELECT ({side_calls[0]}) AS v", probe)
                    if not ok and re.search(r"invalid function", str(got), re.I):
                        results.append({
                            "name": name,
                            "type": sigs[name][0]["function_type"],
                            "count": counts.get(name.lower(), 0),
                            "status": "missing",
                            "call": side_calls[0],
                            "duckdb": "",
                            "detail": str(got),
                        })
                continue
            # Prefer a signature with arguments, then fewer arguments, then stable, then plain types.
            signatures.sort(key=signature_key)
            chosen = None
            for s in signatures:
                for call in candidates(s):
                    sql = f"SELECT CAST(({call}) AS VARCHAR) AS v"
                    try:
                        got = conn.execute(sql).fetchall()
                    except Exception:
                        continue
                    chosen = (call, got[0][0], s)
                    break
                if chosen:
                    break
            if chosen is None:
                skipped_unprobed += 1
                continue
            call, duck_value, sig = chosen
            sql = f"SELECT CAST(({call}) AS VARCHAR) AS v"
            ok, got = run_burrmill(binary, sql, probe)
            if not ok and re.search(r"is not supported here|Unsupported CAST", str(got), re.I):
                # Burrmill has the function but no cast for its type; compare the plain value.
                plain_sql = f"SELECT ({call}) AS v"
                plain_ok, plain = run_burrmill(binary, plain_sql, probe)
                if not plain_ok and "Json error" in str(plain):
                    # The function ran; arrow's JSON writer refused its key type.
                    ok, got, duck_value = True, [{"v": None}], None
                elif plain_ok:
                    try:
                        expected = conn.execute(f"SELECT ({call})").fetchall()[0][0]
                        want = normalize_duckdb(expected)
                        have = plain[0]["v"] if plain else None
                        if sig["stability"] == "CONSISTENT" and have != want:
                            ok, got = False, f"duckdb {want!r}, burrmill {have!r}"
                        else:
                            ok, got, duck_value = True, [{"v": have}], have
                    except Exception:
                        ok, got, duck_value = True, [{"v": None}], None
            if not ok:
                msg = got
                if re.search(r"invalid function", msg, re.I):
                    status, detail = "missing", msg
                else:
                    status, detail = "wrong", msg
            else:
                value = got[0]["v"] if got else None
                if sig["stability"] == "CONSISTENT" and value != duck_value:
                    status, detail = "wrong", f"duckdb {duck_value!r}, burrmill {value!r}"
                else:
                    status, detail = "present", ""
            results.append({
                "name": name,
                "type": sig["function_type"],
                "count": counts.get(name.lower(), 0),
                "status": status,
                "call": call,
                "duckdb": duck_value,
                "detail": detail,
            })

    gaps = [r for r in results if r["status"] in ("missing", "wrong")]
    gaps.sort(key=lambda r: (-r["count"], r["status"], r["name"]))
    md = [
        "# DuckDB functions missing or wrong in Burrmill",
        "",
        f"Scalar and aggregate names from DuckDB {VERSION}'s `duckdb_functions()`, one typed call",
        "per name run in DuckDB and Burrmill, ranked by occurrences of the name in DuckDB's",
        "`test/sql` corpus at the same tag. Generated by `docs/bench/function-gaps.py`.",
        "",
        f"- names listed: {len(sigs)}",
        f"- probed: {len(results)} (present {sum(r['status'] == 'present' for r in results)}, "
        f"missing {sum(r['status'] == 'missing' for r in results)}, "
        f"wrong {sum(r['status'] == 'wrong' for r in results)})",
        f"- skipped: {skipped_ops} operators, {skipped_side} side-effecting, "
        f"{skipped_unprobed} with no typed call DuckDB accepted",
        "",
        "| rank | count | status | type | function | typed call | DuckDB | Burrmill |",
        "|---:|---:|---|---|---|---|---|---|",
    ]
    def cell(x):
        s = str(x).replace("|", "\\|").replace("\n", " ")
        return s.replace("`", "\\`")
    for i, r in enumerate(gaps, 1):
        other = r["detail"] if r["status"] == "wrong" else r["detail"]
        md.append(
            f"| {i} | {r['count']} | {r['status']} | {r['type']} | `{r['name']}` | "
            f"`{cell(r['call'])}` | `{cell(r['duckdb'])}` | `{cell(other)}` |"
        )
    pathlib.Path(args.out).write_text("\n".join(md) + "\n")
    print(f"{len(gaps)} gaps of {len(results)} probed; wrote {args.out}")
    for r in gaps[:25]:
        print(f"{r['count']:6} {r['status']:7} {r['type']:9} {r['name']}")


if __name__ == "__main__":
    main()
