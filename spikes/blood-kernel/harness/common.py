"""Running the engines and putting their answers in one canonical form."""
import csv, io, math, os, struct, subprocess

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUILD = os.path.join(HERE, "build")
DUCKDB = os.environ.get("DUCKDB", os.path.expanduser("~/orchestra/cargo-target/burrmill/duckdb-2.0.1/duckdb"))
BLOOD_KERNEL = os.path.join(BUILD, "burrmill-blood")
BURRMILL = os.path.join(BUILD, "burrmill")
CONVERT = os.path.join(BUILD, "bkc-convert")
NULL = "\\N"

LINEITEM = ["l_shipdate", "l_discount", "l_quantity", "l_extendedprice", "l_tax", "l_returnflag", "l_linestatus"]
CHAR1 = "l_returnflag,l_linestatus"

WHERE_Q6 = ("l_shipdate >= date '1994-01-01' and l_shipdate < date '1995-01-01' "
            "and l_discount between 0.05 and 0.07 and l_quantity < 24")

# Column kinds: an integer says a DECIMAL of that scale, printed with exactly that many places.
KINDS = {
    "q6": [4],
    "q1": ["key", "key", 2, 2, 4, 6, "f", "f", "f", "int"],
}


def sql(query, table, engine="duckdb", val=None, key=None, vty=None, kty=None):
    """The SQL both DuckDB and burrmill run for one kernel."""
    if query == "q6":
        return f"select sum(l_extendedprice * l_discount) revenue from {table} where {WHERE_Q6}"
    if query == "q1":
        flag, status = "l_returnflag", "l_linestatus"
        if engine == "duckdb":
            flag, status = f"hex({flag})", f"hex({status})"
        return (f"select {flag} a, {status} b, sum(l_quantity) c, sum(l_extendedprice) d, "
                "sum(l_extendedprice * (1 - l_discount)) e, "
                "sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) f, "
                "avg(l_quantity) g, avg(l_extendedprice) h, avg(l_discount) i, count(*) j "
                f"from {table} where l_shipdate <= date '1998-09-02' group by l_returnflag, l_linestatus")
    aggs = f"count(*) as n_rows, count({val}) n, sum({val}) s, min({val}) lo, max({val}) hi"
    if key is None:
        return f"select {aggs} from {table}"
    shown = key
    if kty == "str" and engine == "duckdb":
        shown = f"'x' || hex({key})"
    return f"select {shown} k, {aggs} from {table} group by {key}"


def agg_kinds(key, vty, kty):
    v = "f" if vty == "f64" else "int"
    k = [] if key is None else ["key" if kty == "str" else "int"]
    return k + ["int", "int", v, v, v]


def bits(x):
    if math.isnan(x):
        return "fnan"
    return "f%d" % struct.unpack("<Q", struct.pack("<d", x))[0]


def cell(text, kind, engine):
    """One value as canonical text. Exact: no rounding, no tolerance."""
    if text == NULL:
        return NULL
    if kind == "f":
        if engine == "kernel":
            return bits(struct.unpack("<d", struct.pack("<Q", int(text[1:])))[0])
        return bits(float(text))
    if kind == "int":
        return str(int(text))
    if kind == "key":
        return text[1:] if text.startswith("x") else text
    if engine == "kernel":
        return str(int(text))
    whole, _, frac = text.partition(".")
    if len(frac) != kind:
        raise ValueError(f"{engine} printed {text!r}, expected scale {kind}")
    return str(int(whole + frac))


def canonical(out, kinds, engine):
    rows = list(csv.reader(io.StringIO(out)))[1:]
    got = []
    for r in rows:
        if len(r) != len(kinds):
            raise ValueError(f"{engine}: {len(r)} columns, expected {len(kinds)}: {r}")
        got.append(",".join(cell(t, k, engine) for t, k in zip(r, kinds)))
    return sorted(got)


def run(cmd, timeout=600, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, **kw)


def convert(parquet, bkc, columns, char1="-"):
    r = run([CONVERT, bkc, ",".join(columns), char1, parquet])
    if r.returncode != 0:
        raise RuntimeError(f"bkc-convert failed: {r.stderr}")


def kernel(query, bkc, val=None, key=None):
    cmd = [BLOOD_KERNEL, query, bkc]
    if query == "agg":
        cmd += [val] + ([key] if key else [])
    return run(cmd)


def duckdb_script(script):
    return run([DUCKDB, "-no-agent"], input=script)
