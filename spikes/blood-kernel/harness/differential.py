#!/usr/bin/env python3
"""DuckDB differential over the six non-happy-path categories, a seeded property/fuzz
run, and clean-failure checks on damaged files. Writes receipts/parity.json.

usage: differential.py [--fuzz N] [--seed S] [--out receipts/parity.json]
"""
import argparse, collections, json, math, os, random, shutil, struct, sys, tempfile, time
from common import *

I64MIN, I64MAX = -(2**63), 2**63 - 1
CATEGORIES = {
    1: "NULLs", 2: "empty, single-row and batch boundaries", 3: "high-cardinality and skewed keys",
    4: "numeric boundaries, NaN, overflow", 5: "string edge cases", 6: "damaged input",
    0: "TPC-H shaped happy path and predicate boundaries",
}
STRINGS = ["", "a", "A", "a ", " a", "1", "01", "1.0", "-0", "NaN", "NULL", "null", "\\N", "a,b", 'a"b',
           "a'b", "a|b", "a\tb", "a\nb", "a\r\nb", "é", "é", "日本語", "🌲🔥", "x" * 23, "x" * 24,
           "y" * 4000, "y" * 3999 + "z"]
FLOATS = ["0.0", "-0.0", "1.0", "-1.0", "0.1", "0.2", "0.3", "1e308", "-1e308", "1.7976931348623157e308",
          "5e-324", "-5e-324", "2.2250738585072014e-308", "nan", "inf", "-inf", "9007199254740993"]
INTS = [I64MIN, I64MIN + 1, -(2**32), -1, 0, 1, 2**31, 2**53 + 1, I64MAX - 1, I64MAX]


def lit(v, ty):
    if v is None:
        return "NULL"
    if ty == "str":
        return f"decode(from_hex('{v.encode().hex()}'))" if v else "''"
    if ty in ("f64", "dec", "date"):
        return f"'{v}'"
    return f"'{v}'"


SQLTYPE = {"str": "VARCHAR", "f64": "DOUBLE", "i64": "BIGINT", "dec": "DECIMAL(15,2)", "date": "DATE"}


class Case:
    """A table (name -> (type, values)) and the kernel to run over it."""
    def __init__(self, cat, name, query, cols, val=None, key=None):
        self.cat, self.name, self.query, self.cols, self.val, self.key = cat, name, query, cols, val, key

    def create(self):
        names = list(self.cols)
        types = [self.cols[n][0] for n in names]
        n = len(self.cols[names[0]][1])
        head = ", ".join(f"{c} {SQLTYPE[t]}" for c, t in zip(names, types))
        out = [f"create or replace table t({head});"]
        rows = ["(" + ",".join(lit(self.cols[c][1][i], t) for c, t in zip(names, types)) + ")" for i in range(n)]
        for at in range(0, n, 5000):
            out.append("insert into t values " + ",".join(rows[at:at + 5000]) + ";")
        return "\n".join(out)

    def vty(self):
        return self.cols[self.val][0] if self.val else None

    def kty(self):
        return self.cols[self.key][0] if self.key else None

    def kinds(self):
        return KINDS[self.query] if self.query != "agg" else agg_kinds(self.key, self.vty(), self.kty())


def check_batch(cases, work, burrmill, tally, failures):
    """One DuckDB process writes every case's Parquet file and answer; then each kernel runs."""
    script = ["set threads=1;"]
    for i, c in enumerate(cases):
        p, r = f"{work}/{i}.parquet", f"{work}/{i}.duck.csv"
        q = sql(c.query, f"read_parquet('{p}')", "duckdb", c.val, c.key, c.vty(), c.kty())
        script.append(c.create())
        script.append(f"copy t to '{p}' (format parquet);")
        script.append(f"copy ({q}) to '{r}' (header, delimiter ',', nullstr '\\N');")
    d = duckdb_script("\n".join(script) + "\n")
    for i, c in enumerate(cases):
        p, r, b = f"{work}/{i}.parquet", f"{work}/{i}.duck.csv", f"{work}/{i}.bkc"
        t = tally.setdefault(c.cat, {"cases": 0, "passed": 0, "both_error": 0,
                                     "burrmill_cases": 0, "burrmill_passed": 0})
        t["cases"] += 1
        try:
            if not os.path.exists(p):
                raise RuntimeError("DuckDB wrote no fixture: " + d.stderr[:500])
            convert(p, b, list(c.cols), CHAR1 if c.query == "q1" else "-")
            k = kernel(c.query, b, c.val, c.key)
            clean = k.returncode == 2 and k.stderr.startswith("error:")
            if not os.path.exists(r):
                # DuckDB refused the query, so the kernel has to refuse it too.
                if not clean:
                    raise RuntimeError(f"DuckDB errored, kernel exit {k.returncode}: {k.stdout[:200]}")
                t["both_error"] += 1
            else:
                if k.returncode != 0:
                    raise RuntimeError(f"kernel exit {k.returncode}: {k.stderr[:300]}")
                want = canonical(open(r, newline="").read(), c.kinds(), "duckdb")
                got = canonical(k.stdout, c.kinds(), "kernel")
                if want != got:
                    raise RuntimeError(f"mismatch\n duckdb {want[:6]}\n kernel {got[:6]}")
            t["passed"] += 1
        except Exception as e:  # noqa: BLE001 - every failure is recorded, none is skipped
            failures.append({"case": c.name, "category": c.cat, "error": str(e)[:900]})
        if burrmill:
            run_burrmill(c, p, r, t, failures)
    for f in os.listdir(work):
        os.remove(os.path.join(work, f))


def classify(want, got):
    """What kind of difference: float rounding, the sign of a zero, or a wrong value."""
    if len(want) != len(got):
        return "wrong value"
    kinds = set()
    for x, y in zip(want, got):
        for a, b in zip(x.split(","), y.split(",")):
            if a == b:
                continue
            if not (a[:1] == b[:1] == "f") or "fnan" in (a, b):
                return "wrong value"
            u, v = (struct.unpack("<d", struct.pack("<Q", int(z[1:])))[0] for z in (a, b))
            if u == v:
                kinds.add("zero sign")
            elif math.isfinite(u) and math.isfinite(v) and abs(u - v) <= 1e-9 * max(abs(u), abs(v)):
                kinds.add("float rounding")
            else:
                return "wrong value"
    return " and ".join(sorted(kinds)) or "wrong value"


def run_burrmill(c, p, r, t, failures):
    """burrmill writes Parquet, and DuckDB prints that file the way it prints its own answer, so
    NULL, "", NaN and every double survive the trip exactly."""
    t["burrmill_cases"] += 1
    kind = "error"
    q = sql(c.query, "t", "burrmill", c.val, c.key, c.vty(), c.kty())
    out, shown = f"{p}.burrmill.parquet", f"{p}.burrmill.csv"
    b = run([BURRMILL, "q", q, f"t={p}", "--threads", "1", "--format", "parquet", "--out", out])
    try:
        if not os.path.exists(r):
            if b.returncode == 0:
                kind = "answered where DuckDB refuses"
                raise RuntimeError("DuckDB errored and burrmill answered")
        else:
            if b.returncode != 0:
                raise RuntimeError(b.stderr[:300])
            if not os.path.exists(out) or os.path.getsize(out) < 12:
                # For no rows burrmill writes no Parquet file: compare its CSV's row count.
                z = run([BURRMILL, "q", q, f"t={p}", "--threads", "1", "--format", "csv"])
                if z.returncode != 0 or len(z.stdout.splitlines()) > 1 or canonical(
                        open(r, newline="").read(), c.kinds(), "duckdb"):
                    raise RuntimeError("burrmill wrote no result file: " + z.stdout[:200])
                t["burrmill_passed"] += 1
                return
            cols = "*"
            if c.query == "q1":
                cols = "hex(a), hex(b), c, d, e, f, g, h, i, j"
            elif c.key and c.kty() == "str":
                cols = "'x' || hex(k), n_rows, n, s, lo, hi"
            d = duckdb_script(f"copy (select {cols} from read_parquet('{out}')) to '{shown}' "
                              "(header, nullstr '\\N');\n")
            if not os.path.exists(shown):
                raise RuntimeError("DuckDB could not read burrmill's answer: " + d.stderr[:200])
            want = canonical(open(r, newline="").read(), c.kinds(), "duckdb")
            got = canonical(open(shown, newline="").read(), c.kinds(), "duckdb")
            if want != got:
                kind = classify(want, got)
                raise RuntimeError(f"mismatch\n duckdb {want[:4]}\n burrmill {got[:4]}")
        t["burrmill_passed"] += 1
    except Exception as e:  # noqa: BLE001
        failures.append({"case": c.name, "category": c.cat, "engine": "burrmill", "kind": kind,
                         "error": str(e)[:600]})


def pick(rng, n, values, nulls):
    return [None if rng.random() < nulls else rng.choice(values) for _ in range(n)]


def dec(cents):
    s = "-" if cents < 0 else ""
    return f"{s}{abs(cents) // 100}.{abs(cents) % 100:02d}"


def lineitem(rng, n, nulls=0.0, extreme=False, all_null=(), ship=None, disc=None, qty=None, flags="ANRFO"):
    ship = ship or ["1993-12-31", "1994-01-01", "1994-06-15", "1994-12-31", "1995-01-01", "1998-09-02", "1998-09-03"]
    disc = disc or ["0.00", "0.04", "0.05", "0.06", "0.07", "0.08", "0.10"]
    qty = qty or ["1.00", "23.99", "24.00", "24.01", "50.00"]
    price = [dec(rng.randrange(90000, 10000000)) for _ in range(50)]
    tax = ["0.00", "0.02", "0.08"]
    if extreme:
        price += ["9999999999999.99", "-9999999999999.99", "99999999999.99", "0.01", "-0.01"]
        disc = disc + ["-99.00", "9999999999999.99"]
        tax += ["99999.00", "-1.00"]
    pools = {"l_shipdate": ("date", ship), "l_discount": ("dec", disc), "l_quantity": ("dec", qty),
             "l_extendedprice": ("dec", price), "l_tax": ("dec", tax),
             "l_returnflag": ("str", list(flags)), "l_linestatus": ("str", list(flags))}
    return {k: (t, [None] * n if k in all_null else pick(rng, n, v, nulls)) for k, (t, v) in pools.items()}


def keyed(rng, n, keys, vals, vty, kty="i64", knull=0.0, vnull=0.0):
    k = [None if rng.random() < knull else keys(rng) for _ in range(n)]
    v = [None if rng.random() < vnull else vals(rng) for _ in range(n)]
    return {"k": (kty, k), "v": (vty, v)}


def small_i(rng):
    return rng.randrange(-1000, 1000)


def small_f(rng):
    return repr(rng.uniform(-1e6, 1e6))


def four(cat, name, cols_q, rng, n, **kw):
    """The same situation through all of Q6, Q1 and grouped and ungrouped aggregates."""
    nulls = kw.get("nulls", 0.0)
    out = [Case(cat, f"{name} q6", "q6", lineitem(rng, n, **cols_q)),
           Case(cat, f"{name} q1", "q1", lineitem(rng, n, **cols_q))]
    for vty, vals in (("i64", small_i), ("f64", small_f)):
        cols = keyed(rng, n, lambda r: r.randrange(5), vals, vty, knull=nulls, vnull=nulls)
        out.append(Case(cat, f"{name} agg {vty}", "agg", cols, val="v"))
        out.append(Case(cat, f"{name} agg {vty} by key", "agg", cols, val="v", key="k"))
    return out


def fixed_cases(rng):
    cases = []
    # 0: realistic data and predicate edges
    for n in (100, 1000, 5000):
        cases += four(0, f"tpch-shaped {n}", {}, rng, n)
    for d in ("1993-12-31", "1994-01-01", "1994-12-31", "1995-01-01", "1998-09-02", "1998-09-03"):
        for disc in ("0.04", "0.05", "0.07", "0.08"):
            cases.append(Case(0, f"boundary {d} {disc}", "q6",
                              lineitem(rng, 20, ship=[d], disc=[disc], qty=["23.99", "24.00"])))
        cases.append(Case(0, f"boundary {d}", "q1", lineitem(rng, 20, ship=[d])))
    cases.append(Case(0, "all rows pass", "q6",
                      lineitem(rng, 3000, ship=["1994-06-01"], disc=["0.06"], qty=["1.00"])))
    cases.append(Case(0, "no row passes q6", "q6", lineitem(rng, 3000, ship=["1996-01-01"])))
    cases.append(Case(0, "no row passes q1", "q1", lineitem(rng, 3000, ship=["1999-01-01"])))
    # 1: NULLs
    for rate in (0.05, 0.5, 0.95):
        cases += four(1, f"null rate {rate}", {"nulls": rate}, rng, 2000, nulls=rate)
    for col in LINEITEM:
        for q in ("q6", "q1"):
            cases.append(Case(1, f"all-NULL {col} {q}", q, lineitem(rng, 200, all_null=(col,))))
    for vty in ("i64", "f64"):
        cols = keyed(rng, 500, lambda r: 1, small_i, vty, knull=1.0, vnull=1.0)
        cases += [Case(1, f"all-NULL key and value {vty}", "agg", cols, val="v", key="k"),
                  Case(1, f"all-NULL value {vty}", "agg", cols, val="v")]
    # 2: sizes
    for n in (0, 1, 2, 7, 8, 9, 1023, 1024, 2047, 2048, 2049, 4095, 4096, 4097, 8192, 8193):
        cases += four(2, f"rows {n}", {}, rng, n)
    for n in (122879, 122880, 122881):
        cols = keyed(rng, n, lambda r: r.randrange(3), small_i, "i64")
        cases.append(Case(2, f"row group boundary {n}", "agg", cols, val="v", key="k"))
    # 3: cardinality and skew
    for kty, mk in (("i64", lambda i: i), ("str", lambda i: f"key-{i:07d}")):
        for name, key in (
            ("many distinct", lambda r, mk=mk: mk(r.randrange(10**6))),
            ("one dominant", lambda r, mk=mk: mk(0 if r.random() < 0.98 else r.randrange(5000))),
            ("long tail", lambda r, mk=mk: mk(int(r.paretovariate(0.7)))),
            ("two keys", lambda r, mk=mk: mk(r.randrange(2))),
        ):
            for vty, vals in (("i64", small_i), ("f64", small_f)):
                cols = keyed(rng, 30000, key, vals, vty, kty=kty, knull=0.001)
                cases.append(Case(3, f"{name} {kty} {vty}", "agg", cols, val="v", key="k"))
    for n in (3000, 30000):
        cases.append(Case(3, f"q1 many groups {n}", "q1",
                          lineitem(rng, n, nulls=0.02, flags="".join(map(chr, range(33, 127))))))
    # 4: numeric boundaries
    for name, vals in (("int64 edges", INTS), ("max twice", [I64MAX]), ("min twice", [I64MIN]),
                       ("cancel", [I64MIN, I64MAX]), ("carry", [-1, 1, I64MAX])):
        for n in (1, 2, 3, 1000):
            cols = keyed(rng, n, lambda r: r.randrange(3), lambda r, v=vals: r.choice(v), "i64")
            cases += [Case(4, f"{name} {n}", "agg", cols, val="v"),
                      Case(4, f"{name} {n} by key", "agg", cols, val="v", key="k")]
    for a in FLOATS:
        for b in FLOATS:
            cols = {"k": ("i64", [1, 1]), "v": ("f64", [a, b])}
            cases.append(Case(4, f"floats {a} {b}", "agg", cols, val="v", key="k" if rng.random() < 0.5 else None))
    for n in (3, 50, 3000):
        for t in range(4):
            cols = keyed(rng, n, lambda r: r.randrange(3), lambda r: r.choice(FLOATS), "f64")
            cases.append(Case(4, f"float soup {n}.{t}", "agg", cols, val="v", key="k" if t % 2 else None))
    for n in (1, 3, 20, 500):
        for t in range(6):
            kw = {"extreme": True, "ship": ["1994-06-01"], "qty": ["1.00"]}
            cases.append(Case(4, f"decimal extremes q1 {n}.{t}", "q1", lineitem(rng, n, **kw)))
            kw["disc"] = ["0.05", "0.07"]
            cases.append(Case(4, f"decimal extremes q6 {n}.{t}", "q6", lineitem(rng, n, **kw)))
    # 5: strings
    for n in (len(STRINGS), 500, 5000):
        for vty, vals in (("i64", small_i), ("f64", small_f)):
            cols = keyed(rng, n, lambda r: r.choice(STRINGS), vals, vty, kty="str", knull=0.1, vnull=0.1)
            cases.append(Case(5, f"strings {n} {vty}", "agg", cols, val="v", key="k"))
    for s in STRINGS:
        cols = {"k": ("str", [s, s, None, ""]), "v": ("i64", [1, 2, 3, 4])}
        cases.append(Case(5, f"string {s[:12]!r}", "agg", cols, val="v", key="k"))
    return cases


def random_case(rng, i):
    n = rng.choice([0, 1, 2, rng.randrange(3, 40), rng.randrange(3, 400), rng.choice([2047, 2048, 2049])
                    if rng.random() < 0.1 else rng.randrange(3, 120)])
    nulls = rng.choice([0.0, 0.0, 0.1, 0.5, 1.0 if rng.random() < 0.1 else 0.3])
    query = rng.choice(["q6", "q1", "agg", "agg", "agg", "agg"])
    name = f"fuzz {i} {query} n={n} nulls={nulls}"
    if query != "agg":
        extreme = rng.random() < 0.15
        flags = rng.choice(["AN", "ANRFO", "ab ,\"'|1"])
        return Case("fuzz", name, query, lineitem(rng, n, nulls=nulls, extreme=extreme, flags=flags))
    vty = rng.choice(["i64", "f64"])
    vals = rng.choice([small_i, lambda r: r.choice(INTS), lambda r: r.randrange(I64MIN, I64MAX + 1)]
                      if vty == "i64" else
                      [small_f, lambda r: r.choice(FLOATS), lambda r: repr(r.uniform(-1, 1) * 10.0 ** r.randrange(-300, 300))])
    kty = rng.choice(["i64", "str"])
    card = rng.choice([1, 3, 20, 10**6])
    if kty == "i64":
        key = rng.choice([lambda r: r.randrange(card), lambda r: r.choice(INTS)])
    else:
        key = rng.choice([lambda r: r.choice(STRINGS[:26]), lambda r: str(r.randrange(card)),
                          lambda r: "".join(r.choice("aé, \"\\0'日") for _ in range(r.randrange(6)))])
    cols = keyed(rng, n, key, vals, vty, kty=kty, knull=nulls / 2, vnull=nulls)
    return Case("fuzz", name, query="agg", cols=cols, val="v", key="k" if rng.random() < 0.8 else None)


def damaged(rng, work, tally, failures, flips):
    """Truncated, mislabelled and corrupted files: exit 2 with a message, never a trap."""
    cols = {"k": ("str", ["a", None, "bb", "ccc"] * 20), "v": ("i64", [1, 2, None, 4] * 20)}
    li = lineitem(rng, 64, nulls=0.1)
    files = []
    for name, c in (("agg", Case(6, "d", "agg", cols, "v", "k")), ("q6", Case(6, "d", "q6", li)),
                    ("q1", Case(6, "d", "q1", li))):
        p = f"{work}/{name}.parquet"
        duckdb_script(c.create() + f"\ncopy t to '{p}' (format parquet);\n")
        convert(p, f"{work}/{name}.bkc", list(c.cols), CHAR1 if name == "q1" else "-")
        files.append((c, open(f"{work}/{name}.bkc", "rb").read()))
    t = tally.setdefault(6, {"cases": 0, "passed": 0})

    def expect_clean(c, data, label):
        path = f"{work}/bad.bkc"
        with open(path, "wb") as f:
            f.write(data)
        k = kernel(c.query, path, c.val, c.key)
        t["cases"] += 1
        if k.returncode == 2 and k.stderr.startswith("error:") and not k.stdout:
            t["passed"] += 1
        else:
            failures.append({"case": label, "category": 6, "error": f"exit {k.returncode}: {k.stderr[:200]}"})

    for c, good in files:
        ok = kernel(c.query, f"{work}/{c.query}.bkc", c.val, c.key)
        if ok.returncode != 0:
            raise RuntimeError(f"undamaged {c.query} file rejected: {ok.stderr}")
        for at in sorted({0, 1, 3, 4, 7, 8, 15, 16, 17, 20, len(good) // 2, len(good) - 9, len(good) - 1}
                         | {rng.randrange(len(good)) for _ in range(40)}):
            expect_clean(c, good[:at], f"{c.query} truncated at {at}")
        expect_clean(c, b"PAR1" + good[4:], f"{c.query} bad magic")
        for ncols in (0, 1, 3, 5, 8, 65, 2**32 - 1):
            if ncols != int.from_bytes(good[4:8], "little"):
                expect_clean(c, good[:4] + ncols.to_bytes(4, "little") + good[8:], f"{c.query} ncols {ncols}")
        for rows in (0, 1, 63, 65, 79, 81, 10**9, 2**61, 2**64 - 1):
            if rows != int.from_bytes(good[8:16], "little"):
                expect_clean(c, good[:8] + rows.to_bytes(8, "little") + good[16:], f"{c.query} rows {rows}")
        expect_clean(c, good + b"\0", f"{c.query} trailing byte")
        for i in range(flips):
            at = rng.randrange(len(good))
            x = bytearray(good)
            x[at] ^= 1 << rng.randrange(8)
            expect_clean(c, bytes(x), f"{c.query} bit flip {i} at {at}")
        expect_clean(c, bytes(rng.randrange(256) for _ in range(512)), f"{c.query} random bytes")
    missing = kernel("q6", f"{work}/does-not-exist.bkc")
    t["cases"] += 1
    if missing.returncode == 2 and missing.stderr.startswith("error:"):
        t["passed"] += 1
    for f in os.listdir(work):
        os.remove(os.path.join(work, f))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--fuzz", type=int, default=10000)
    ap.add_argument("--seed", type=int, default=20261224)
    ap.add_argument("--flips", type=int, default=300)
    ap.add_argument("--out", default=os.path.join(HERE, "receipts", "parity.json"))
    ap.add_argument("--no-burrmill", action="store_true")
    a = ap.parse_args()
    started = time.time()
    work = tempfile.mkdtemp(prefix="bkparity-")
    burrmill = not a.no_burrmill
    tally, failures = {}, []
    rng = random.Random(a.seed)
    cases = fixed_cases(rng)
    for at in range(0, len(cases), 25):
        check_batch(cases[at:at + 25], work, burrmill, tally, failures)
    damaged(rng, work, tally, failures, a.flips)
    frng = random.Random(a.seed + 1)
    for at in range(0, a.fuzz, 200):
        batch = [random_case(frng, i) for i in range(at, min(at + 200, a.fuzz))]
        check_batch(batch, work, False, tally, failures)
    shutil.rmtree(work)
    fuzz = tally.pop("fuzz", {"cases": 0, "passed": 0, "both_error": 0})
    cats = {str(k): dict(name=CATEGORIES[k], **tally[k]) for k in sorted(tally)}
    diff = [v for k, v in tally.items() if k != 6]
    total = {
        "duckdb_cases": sum(v["cases"] for v in diff), "duckdb_passed": sum(v["passed"] for v in diff),
        "damaged_cases": tally[6]["cases"], "damaged_passed": tally[6]["passed"],
        "fuzz_cases": fuzz["cases"], "fuzz_passed": fuzz["passed"], "fuzz_both_error": fuzz["both_error"],
        "burrmill_cases": sum(v["burrmill_cases"] for v in diff),
        "burrmill_passed": sum(v["burrmill_passed"] for v in diff),
    }
    receipt = {"seed": a.seed, "fuzz_seed": a.seed + 1, "flips_per_file": a.flips, "categories": cats,
               "totals": total, "failures": [x for x in failures if x.get("engine") != "burrmill"][:60],
               "burrmill_failure_kinds": dict(collections.Counter(
                   x["kind"] for x in failures if x.get("engine") == "burrmill")),
               "burrmill_failures": [x for x in failures if x.get("engine") == "burrmill"],
               "seconds": round(time.time() - started, 1)}
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out, "w") as f:
        json.dump(receipt, f, indent=1)
        f.write("\n")
    for k, v in cats.items():
        extra = f", both refused {v['both_error']}" if v.get("both_error") else ""
        oracle = "clean refusal" if k == "6" else "DuckDB"
        print(f"category {k} {v['name']}: {oracle} {v['passed']}/{v['cases']}{extra}")
    print(headline(total))
    print(f"burrmill vs DuckDB on the fixed cases: {total['burrmill_passed']}/{total['burrmill_cases']}")
    for x in failures[:8]:
        print("FAIL", x.get("engine", "blood"), x["category"], x["case"], x["error"][:300], file=sys.stderr)
    return 1 if any(x.get("engine") != "burrmill" for x in failures) else 0


def headline(t):
    return (f"DuckDB differential: {t['duckdb_passed']}/{t['duckdb_cases']} passed; "
            f"property/fuzz: {t['fuzz_passed']}/{t['fuzz_cases']} passed; "
            f"damaged input: {t['damaged_passed']}/{t['damaged_cases']} refused cleanly")


if __name__ == "__main__":
    sys.exit(main())
