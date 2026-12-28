#!/usr/bin/env python3
"""Seeded differential sweep of burrmill against the DuckDB CLI (stdlib only; see README.md).

    sweep.py --duckdb PATH --runner PATH --out DIR [--seeds A:B] [--queries N] [--minutes M]
    sweep.py ... --replay SEED SCALE 'SQL'      one statement over one dataset, every configuration
"""

import argparse
import csv
import io
import json
import os
import random
import re
import select
import subprocess
import sys
import time

TABLES = ("t", "u")
NAMES = "id|k|g|v|d|f|dt|b"
COLUMNS = [("id", "BIGINT"), ("k", "INTEGER"), ("g", "VARCHAR"), ("v", "BIGINT"),
           ("d", "DECIMAL(10,2)"), ("f", "DOUBLE"), ("dt", "DATE"), ("b", "BOOLEAN"),
           ("pad", "VARCHAR")]
SCALES = {
    # rows per file, small memory budget, timeout in seconds
    "small": ((0, 40), 4 << 20, 30),
    "mid": ((3000, 20000), 12 << 20, 60),
    "big": ((110000, 130000), 32 << 20, 120),
}
MODES = ("default", "deterministic", "strict")


def scale_of(seed):
    return ("small", "small", "mid", "small", "mid", "big")[seed % 6]


# ---------------------------------------------------------------- data

def dataset(seed, scale, work, duckdb):
    """Writes t and u as 2-4 Parquet files each; returns {table: [files]}."""
    root = os.path.join(work, f"d{seed}-{scale}")
    rng = random.Random(f"data {seed} {scale}")
    lo, hi = SCALES[scale][0]
    tables, script = {}, []
    ids = 0
    for t in TABLES:
        nfiles = rng.randint(2, 4)
        if scale == "big":
            nfiles = 3 if t == "t" else 2
        sizes = [rng.randint(lo, hi) for _ in range(nfiles)]
        distinct = 6 if scale == "small" else max(5, sum(sizes) // 3)
        null = rng.choice((0.0, 0.05, 0.2))
        files = []
        for i, n in enumerate(sizes):
            path = os.path.join(root, f"{t}-{i}.parquet")
            files.append(path)
            if os.path.exists(path):
                ids += n
                continue
            os.makedirs(root, exist_ok=True)
            rows = io.StringIO()
            for _ in range(n):
                ids += 1
                def some(x):
                    return "\\N" if rng.random() < null else x
                hot = scale != "small" and rng.random() < 0.002
                row = [
                    str(ids),
                    some(str(7 if hot else rng.randrange(distinct))),
                    some(rng.choice(("a", "b", "ab", "B", "zz", '""', "c d"))),
                    some(str(rng.randint(-20, 20) if rng.random() < 0.7
                             else rng.randint(-10**6, 10**6))),
                    some(f"{rng.randint(-2000, 2000) / 100:.2f}"),
                    some(str(rng.randint(-40, 40) / 4)),
                    some(f"2026-{rng.randint(1, 3):02d}-{rng.randint(1, 28):02d}"),
                    some(rng.choice(("true", "false"))),
                    "%040x" % rng.getrandbits(160) if scale == "big" else "p",
                ]
                rows.write(",".join(row) + "\n")
            raw = path + ".csv"
            with open(raw, "w") as fh:
                fh.write(rows.getvalue())
            cols = ", ".join(f"'{c}': '{ty}'" for c, ty in COLUMNS)
            group = 64 if scale == "small" else 10000
            script.append(
                f"COPY (SELECT * FROM read_csv('{raw}', auto_detect=false, delim=',', quote='\"', header=false, nullstr='\\N', "
                f"allow_quoted_nulls=false, columns={{{cols}}})) TO '{path}' "
                f"(FORMAT parquet, ROW_GROUP_SIZE {group});")
        tables[t] = files
    if script:
        subprocess.run([duckdb, "-no-agent", "-bail"], input="\n".join(script), text=True,
                       check=True, capture_output=True)
        for f in os.listdir(root):
            if f.endswith(".csv"):
                os.remove(os.path.join(root, f))
    return tables


# ---------------------------------------------------------------- statements

class Gen:
    def __init__(self, rng, scale):
        self.r, self.scale = rng, scale

    def pred(self, a="", has=None):
        r = self.r
        p = a + "." if a else ""
        atoms = [
            f"{p}v > {r.randint(-20, 20)}", f"{p}k < {r.randint(1, 5)}", f"{p}g = 'a'",
            f"{p}g <> ''", f"{p}g IS NULL", f"{p}v IS NOT NULL", f"{p}b", f"NOT {p}b",
            f"{p}d >= {r.randint(-10, 10)}.5", f"{p}f < {r.randint(-5, 5)}",
            f"{p}dt < DATE '2026-02-{r.randint(1, 28):02d}'", f"{p}k IN (1, 3, NULL)",
            f"{p}v BETWEEN -5 AND {r.randint(0, 20)}", f"{p}id % {r.randint(2, 7)} = 0",
        ]
        if has:
            atoms = [x for x in atoms if set(re.findall(r"\b%s(%s)\b" % (re.escape(p), NAMES), x))
                     <= set(has)]
        x = r.choice(atoms)
        if r.random() < 0.3:
            x = f"({x} {r.choice(('AND', 'OR'))} {r.choice(atoms)})"
        return x

    def where(self, a="", p=0.5, has=None):
        return f" WHERE {self.pred(a, has)}" if self.r.random() < p else ""

    def cols(self, n=None, pool=("k", "g", "v", "d", "f", "dt", "b")):
        n = n or self.r.randint(1, 3)
        return self.r.sample(pool, n)

    def direction(self):
        return self.r.choice(("", "", " ASC", " DESC")) + self.r.choice(
            ("", "", " NULLS FIRST", " NULLS LAST"))

    def keys(self, a=""):
        p = a + "." if a else ""
        out = []
        for c in self.cols(self.r.randint(1, 2)):
            e = p + c
            if c == "v" and self.r.random() < 0.3:
                e = f"({p}v % 7)"
            if c == "g" and self.r.random() < 0.2:
                e = f"lower({p}g)"
            out.append(e + self.direction())
        return ", ".join(out)

    def limit(self):
        n = self.r.choice((0, 1, 2, 3, 7, 20, 100))
        s = f" LIMIT {n}"
        if self.r.random() < 0.4:
            s += f" OFFSET {self.r.choice((1, 2, 5, 50, 1000, 9000))}"
        return s

    def summary(self, inner, names):
        """An aggregate over `inner`, so a large answer compares as one row."""
        aggs = ["count(*)"]
        for n in names:
            aggs += [f"count({n})", f"min({n})", f"max({n})"]
            if n not in ("g", "ag", "gx", "dt", "b"):
                aggs.append(f"sum({n})")
        return f"SELECT {', '.join(aggs)} FROM ({inner}) AS s"

    # Each family returns (sql, ordered).

    def order_limit(self):
        r = self.r
        cols = ", ".join(self.cols(r.randint(1, 2)) + (["id"] if r.random() < 0.2 else []))
        t = r.choice(TABLES)
        order = f" ORDER BY {self.keys()}, id"
        shape = r.randrange(7)
        if shape == 0:
            return f"SELECT {cols} FROM {t}{self.where()}{order}{self.limit()}", True
        if shape == 1:
            inner = f"SELECT id, k, g, v, d, f, dt, b FROM {t}{self.where()}{order}{self.limit()}"
            return self.summary(inner, ["id", "k", "v"]), False
        if shape == 2:
            src = (f"(SELECT * FROM t{self.where()} UNION ALL SELECT * FROM u{self.where()}) AS x")
            return f"SELECT {cols} FROM {src}{order}{self.limit()}", True
        if shape == 3:
            on = r.choice(("k", "g", "b", "k, g"))
            return (f"SELECT DISTINCT ON ({on}) {on}, v, id FROM {t}{self.where()} "
                    f"ORDER BY {on}, {self.keys()}, id{self.limit()}"), True
        if shape == 4:
            return (f"SELECT {cols} FROM (SELECT * FROM {t}{order}{self.limit()}) AS x"
                    f"{self.where()}{order}{self.limit()}"), True
        if shape == 5:
            g = r.choice(("k", "g", "dt"))
            return (f"SELECT {g} FROM {t}{self.where()} GROUP BY {g} "
                    f"ORDER BY {r.choice(('sum(v)', 'count(*)', 'max(d)', 'min(id)'))}"
                    f"{self.direction()}, {g}{self.limit()}"), True
        return (f"SELECT t.g, u.v FROM t JOIN u ON t.k = u.k{self.where('t')} "
                f"ORDER BY {self.keys('t')}, t.id, u.id{self.limit()}"), True

    def residual(self, has=None):
        r = self.r
        atoms = (
            "a.v < c.v", "a.v <> c.v", "a.d > c.d", "a.g <> c.g", "a.g < c.g",
            "a.dt <= c.dt", "a.f + c.f > 0", "a.id < c.id", "(a.v > 0 OR c.v > 0)",
            "a.b <> c.b", "c.v - a.v BETWEEN 0 AND 5", "coalesce(a.v, 0) < coalesce(c.d, 1)",
            "a.v > 3", "c.v > 3", "a.g IS DISTINCT FROM c.g",
        )
        if has:
            atoms = [x for x in atoms if set(re.findall(r"\b[ac]\.(%s)\b" % NAMES, x)) <= set(has)]
        return r.choice(atoms)

    def join(self):
        r = self.r
        kind = r.choice(("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"))
        key = r.choice(("a.k = c.k", "a.k = c.k", "a.k = c.k AND a.g = c.g",
                        "a.k IS NOT DISTINCT FROM c.k" if self.scale == "small" else "a.k = c.k",
                        "a.id = c.id"))
        on = f"{key} AND {self.residual()}"
        if r.random() < 0.2:
            on += f" AND {self.residual()}"
        if self.scale == "small" and r.random() < 0.15:
            on = self.residual()
        left = r.choice(TABLES)
        right = r.choice(TABLES)
        if r.random() < 0.3:
            left = f"(SELECT * FROM {left} WHERE {self.pred()})"
        if r.random() < 0.3:
            right = f"(SELECT * FROM {right} WHERE {self.pred()})"
        inner = (f"SELECT a.id AS aid, c.id AS cid, a.g AS ag, c.v AS cv "
                 f"FROM {left} AS a {kind} {right} AS c ON {on}")
        if r.random() < 0.3:
            inner += f" WHERE {self.pred(r.choice(('a', 'c')))}"
        if self.scale == "small" and r.random() < 0.5:
            return inner, False
        if r.random() < 0.3:
            return f"{inner} ORDER BY cv{self.direction()}, aid, cid{self.limit()}", True
        return self.summary(inner, ["aid", "cid", "ag", "cv"]), False

    def semi(self):
        r = self.r
        a, c = r.choice(TABLES), r.choice(TABLES)
        shape = r.randrange(4)
        if shape < 2:
            neg = "NOT " if shape else ""
            sub = (f"{neg}EXISTS (SELECT 1 FROM {c} AS c WHERE c.k = a.k AND "
                   f"{self.residual()})")
        else:
            neg = "NOT " if shape == 3 else ""
            x = r.choice(("k", "v", "g"))
            corr = f" WHERE c.k = a.k AND {self.residual()}" if r.random() < 0.5 else (
                self.where("c", 0.8))
            sub = f"a.{x} {neg}IN (SELECT c.{x} FROM {c} AS c{corr})"
        inner = f"SELECT a.id AS aid, a.g AS ag, a.v AS av FROM {a} AS a WHERE {sub}"
        if r.random() < 0.3:
            inner += f" AND {self.pred('a')}"
        if r.random() < 0.3:
            return f"{inner} ORDER BY av{self.direction()}, aid{self.limit()}", True
        return self.summary(inner, ["aid", "ag", "av"]), False

    def distinct(self):
        r = self.r
        t = r.choice(TABLES)
        cols = self.cols()
        names = ", ".join(cols)
        shape = r.randrange(5)
        if shape == 0:
            sql = f"SELECT DISTINCT {names} FROM {t}{self.where()}"
            order = ", ".join(c + self.direction() for c in cols)
            if self.scale != "small" or r.random() < 0.5:
                return f"{sql} ORDER BY {order}{self.limit()}", True
            return sql, False
        if shape == 1:
            return (f"SELECT count(*), count(DISTINCT {cols[0]}), count(DISTINCT v), "
                    f"sum(DISTINCT v), sum(DISTINCT d), min(DISTINCT g), sum(v) "
                    f"FROM {t}{self.where()}"), False
        if shape == 2:
            g = r.choice(("k", "g", "b", "dt"))
            sql = (f"SELECT {g} AS gk, count(DISTINCT v) AS c, sum(DISTINCT d) AS s, "
                   f"count(*) AS n, count(DISTINCT g) AS cg, max(id) AS m "
                   f"FROM {t}{self.where()} GROUP BY {g}")
            return f"{sql} ORDER BY c{self.direction()}, gk{self.limit()}", True
        if shape == 3:
            return (f"SELECT DISTINCT {names} FROM {t} ORDER BY "
                    f"{', '.join(c + self.direction() for c in cols)}{self.limit()}"), True
        inner = (f"SELECT DISTINCT a.{cols[0]} AS x, c.v AS y FROM t AS a JOIN u AS c "
                 f"ON a.k = c.k{self.where('a')}")
        x = "gx" if cols[0] in ("g", "dt", "b") else "x"
        return self.summary(inner.replace(" AS x,", f" AS {x},"), [x, "y"]), False

    def setop(self):
        r = self.r
        cols = self.cols(r.randint(1, 3))
        names = ", ".join(cols)

        def side():
            return f"SELECT {names} FROM {r.choice(TABLES)}{self.where(p=0.7)}"

        ops = ("UNION", "UNION ALL", "INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL")
        sql = f"{side()} {r.choice(ops)} {side()}"
        if r.random() < 0.3:
            sql = f"({sql}) {r.choice(ops)} {side()}"
        order = ", ".join(c + self.direction() for c in cols)
        if r.random() < 0.5:
            return f"{sql} ORDER BY {order}{self.limit()}", True
        if self.scale == "small":
            return sql, False
        return self.summary(sql, cols), False

    def window(self):
        r = self.r
        t = r.choice(TABLES)
        part = r.choice(("PARTITION BY k", "PARTITION BY g", "PARTITION BY b",
                         "PARTITION BY k, g", ""))
        mode = r.choice(("ROWS", "RANGE", "GROUPS", ""))
        total = True
        if mode == "RANGE":
            order = r.choice(("v", "k", "d", "id", "f"))
            order += r.choice(("", " DESC"))
            total = order.startswith("id")
        elif mode == "GROUPS":
            order = r.choice(("v", "k", "g")) + self.direction()
            total = False
        else:
            order = f"{self.keys()}, id"

        def bound(start):
            n = r.choice((0, 1, 2, 5, 100, 9000))
            c = [f"{n} PRECEDING", "CURRENT ROW", f"{n} FOLLOWING"]
            c.append("UNBOUNDED PRECEDING" if start else "UNBOUNDED FOLLOWING")
            return r.choice(c)

        rank = {"UNBOUNDED PRECEDING": 0, "PRECEDING": 1, "CURRENT ROW": 2, "FOLLOWING": 3,
                "UNBOUNDED FOLLOWING": 4}

        def place(b):
            return rank[b] if b in rank else rank[b.split(" ", 1)[1]]

        frame = ""
        if mode:
            while True:
                a, c = bound(True), bound(False)
                if place(a) <= place(c):
                    break
            frame = f" {mode} BETWEEN {a} AND {c}"
            if r.random() < 0.15:
                frame += r.choice((" EXCLUDE CURRENT ROW", " EXCLUDE GROUP", " EXCLUDE TIES"))
        funcs = ["sum(v)", "count(*)", "count(g)", "min(v)", "max(d)", "sum(d)", "avg(v)",
                 "min(g)", "count(DISTINCT v)" if not frame else "max(f)"]
        if total:
            funcs += ["first_value(v)", "last_value(g)", "nth_value(v, 2)"]
            if not mode:
                funcs += ["row_number()", "lag(v)", "lead(g, 2)", "ntile(4)",
                          "lag(v, 1, -1)", "rank()", "dense_rank()"]
        fs = r.sample(funcs, r.randint(1, 3))
        over = f"OVER ({part}{' ' if part else ''}ORDER BY {order}{frame})"
        ws = ", ".join(f"{f} {over} AS w{i}" for i, f in enumerate(fs))
        inner = f"SELECT id, k, {ws} FROM {t}{self.where(p=0.3)}"
        names = [f"w{i}" for i in range(len(fs))]
        shape = r.randrange(3)
        if shape == 0:
            return f"SELECT * FROM ({inner}) AS s ORDER BY id{self.limit()}", True
        if shape == 1 and self.scale == "small":
            return inner, False
        aggs = ["count(*)"]
        for n, f in zip(names, fs):
            aggs += [f"count({n})", f"min({n})", f"max({n})"]
            if not f.startswith(("min(g", "lead(g", "last_value(g")):
                aggs += [f"sum({n})", f"sum({n} * (id % 97))"]
        return f"SELECT {', '.join(aggs)} FROM ({inner}) AS s", False

    def cte(self):
        r = self.r
        t = r.choice(TABLES)
        mat = r.choice(("", "", " MATERIALIZED", " NOT MATERIALIZED"))
        body = r.choice((
            f"SELECT id, k, g, v, d FROM {t}{self.where()}",
            f"SELECT k AS id, k, min(g) AS g, sum(v) AS v, sum(d) AS d FROM {t}"
            f"{self.where()} GROUP BY k",
            f"SELECT DISTINCT k AS id, k, g, v, d FROM {t}{self.where()}",
            f"SELECT id, k, g, sum(v) OVER (PARTITION BY k) AS v, d FROM {t}{self.where()}",
        ))
        head = f"WITH c AS{mat} ({body}) "
        shape = r.randrange(6)
        has = ("id", "k", "g", "v", "d")

        def where():
            return self.where(has=has)

        if shape == 0:
            inner = (f"SELECT id, v, g FROM c{where()} UNION ALL "
                     f"SELECT id, v, g FROM c{where()}")
            return head + self.summary(inner, ["id", "v", "g"]), False
        if shape == 1:
            inner = (f"SELECT a.id AS x, c.id AS y, c.v AS z FROM c AS a JOIN c "
                     f"ON a.k = c.k AND {self.residual(has)}")
            return head + self.summary(inner, ["x", "y", "z"]), False
        if shape == 2:
            return (head + "SELECT count(*), sum(v), sum(id) FROM c WHERE v > "
                    "(SELECT avg(v) FROM c)"), False
        if shape == 3:
            return (head + "SELECT (SELECT count(*) FROM c), (SELECT sum(v) FROM c), "
                    f"count(*), sum(id) FROM c{where()}"), False
        if shape == 4:
            # Every column, since a CTE body's `id` need not be unique.
            inner = (f"(SELECT id, v FROM c ORDER BY v{self.direction()}, id, g, d{self.limit()}) "
                     f"UNION ALL (SELECT id, v FROM c ORDER BY id DESC, v, g, d{self.limit()})")
            return head + self.summary(inner, ["id", "v"]), False
        return (head + "SELECT count(*), sum(a.v), sum(a.id) FROM c AS a WHERE "
                f"{r.choice(('', 'NOT '))}EXISTS (SELECT 1 FROM c AS x WHERE x.k = a.k "
                "AND x.v <> a.v)"), False

    def subquery(self):
        """Subqueries as values, HAVING, FILTER, QUALIFY, USING and three-way joins."""
        r = self.r
        t, c = r.choice(TABLES), r.choice(TABLES)
        corr = f"c.k = a.k AND {self.residual()}"
        shape = r.randrange(6)
        if shape < 3:
            value = r.choice((
                f"(SELECT count(*) FROM {c} AS c WHERE {corr})",
                f"(SELECT max(c.v) FROM {c} AS c WHERE {corr})",
                f"(SELECT sum(c.d) FROM {c} AS c WHERE c.k = a.k)",
                f"EXISTS (SELECT 1 FROM {c} AS c WHERE {corr})",
                f"a.v IN (SELECT c.v FROM {c} AS c WHERE {corr})",
                f"a.v NOT IN (SELECT c.v FROM {c} AS c{self.where('c')})",
                f"a.k IN (SELECT c.k FROM {c} AS c{self.where('c')})",
            ))
            inner = (f"SELECT a.id AS aid, {value} AS x FROM {t} AS a{self.where('a')}")
            if self.scale != "small":
                inner += " ORDER BY aid" + r.choice((" LIMIT 100", " LIMIT 20 OFFSET 500"))
                return inner, True
            return inner, False
        if shape == 3:
            g = r.choice(("k", "g", "dt", "b"))
            return (f"SELECT {g}, count(*) FILTER (WHERE {self.pred()}), "
                    f"sum(v) FILTER (WHERE {self.pred()}), count(DISTINCT g) FROM {t}"
                    f"{self.where()} GROUP BY {g} HAVING count(*) > {r.randint(0, 3)} "
                    f"ORDER BY {g}{self.direction()}{self.limit()}"), True
        if shape == 4:
            p = r.choice(("k", "g", "k, g"))
            inner = (f"SELECT id, k, v FROM {t}{self.where()} QUALIFY row_number() OVER "
                     f"(PARTITION BY {p} ORDER BY {self.keys()}, id) <= {r.randint(1, 3)}")
            return self.summary(inner, ["id", "k", "v"]), False
        if self.scale == "small":
            join = r.choice(("JOIN", "LEFT JOIN", "FULL JOIN"))
            return (f"SELECT k, a.id, c.id, e.id FROM t AS a {join} u AS c USING (k) "
                    f"{join} t AS e USING (k){self.where('a')}"), False
        inner = (f"SELECT a.id AS aid, c.id AS cid, e.id AS eid FROM t AS a "
                 f"{r.choice(('JOIN', 'LEFT JOIN'))} u AS c ON a.id = c.id "
                 f"{r.choice(('JOIN', 'LEFT JOIN', 'FULL JOIN'))} t AS e ON e.id = c.id AND "
                 f"e.v > a.v")
        return self.summary(inner, ["aid", "cid", "eid"]), False


FAMILIES = ("order_limit", "join", "semi", "distinct", "setop", "window", "cte", "subquery")


# ---------------------------------------------------------------- engines

def duck(args, tables, sql, timeout):
    views = "".join(
        f"CREATE VIEW {t} AS SELECT * FROM read_parquet({json.dumps(f).replace(chr(34), chr(39))});"
        for t, f in tables.items())
    p = subprocess.run(
        [args.duckdb, "-no-agent", "-bail", "-csv", "-noheader", "-nullvalue", "\\N"],
        input=f"SET threads=4;{views}\n{sql};\n", capture_output=True, text=True, timeout=timeout)
    if p.returncode:
        return None, " ".join(p.stderr.split())[:300]
    # DuckDB writes a lone empty string as an empty line, which csv reads as no fields.
    return [r or [""] for r in csv.reader(io.StringIO(p.stdout))], None


class Runner:
    def __init__(self, args, tables, work):
        self.cmd = [args.runner] + [f"{t}={','.join(f)}" for t, f in tables.items()]
        self.p = None
        self.spill = os.path.join(work, "spill")
        os.makedirs(self.spill, exist_ok=True)

    def close(self):
        if self.p:
            self.p.kill()
            self.p.wait()
            self.p = None

    def ask(self, request, timeout):
        if self.p is None:
            self.p = subprocess.Popen(self.cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                      stderr=subprocess.DEVNULL)
        self.p.stdin.write((request + "\n").encode())
        self.p.stdin.flush()
        buf, end = bytearray(), time.time() + timeout
        fd = self.p.stdout.fileno()
        while True:
            at = buf.rfind(b"\x01")
            if at >= 0 and buf.endswith(b"\n"):
                break
            if not select.select([fd], [], [], max(0, end - time.time()))[0]:
                self.close()
                return None, "timeout"
            chunk = os.read(fd, 1 << 16)
            if not chunk:
                code = self.p.wait()
                self.p = None
                return None, f"runner died ({code})"
            buf += chunk
        status = buf[at + 1:].decode().strip()
        if status != "OK":
            return None, status[4:][:300]
        return [line.split("\t") for line in buf[:at].decode().split("\n")[:-1]], None


def configs(scale, spill):
    memory = SCALES[scale][1]
    out = []
    for mode in MODES:
        for threads in (1, 8):
            out.append((f"{mode} t{threads}", mode, threads, 4 << 30, "", "0"))
            out.append((f"{mode} t{threads} spill{memory >> 20}M", mode, threads, memory, spill,
                        "0"))
    # The engine's own one-partition threshold, as the CLI runs.
    out.append(("default t8 shipped", "default", 8, 4 << 30, "", ""))
    return out


# ---------------------------------------------------------------- comparison

NUMBER = re.compile(r"-?(\d+(\.\d*)?|\.\d+)([eE][-+]?\d+)?")


def cell(x):
    if NUMBER.fullmatch(x):
        if re.fullmatch(r"-?\d+", x):
            return str(int(x))
        v = float(x)
        return "0" if v == 0 else "%.12g" % v
    return x


def norm(rows, ordered):
    rows = [tuple(cell(c) for c in row) for row in rows]
    return rows if ordered else sorted(rows)


def kind_of(error):
    m = error.lower()
    if any(s in m for s in ("resources exhausted", "memory", "limit exceeded", "budget")):
        return "refused-memory"
    # A statement the engine says it will not run is a gap, not a fault.
    if any(s in m for s in ("refusing plan", "deterministic mode:", "strict decimals:",
                            "not supported")):
        return "refused"
    return "error"


def evaluate(args, runner, tables, scale, sql, ordered):
    """None if DuckDB refused the statement, else (duck rows, {config: (kind, detail)})."""
    timeout = SCALES[scale][2]
    try:
        want, err = duck(args, tables, sql, timeout)
    except subprocess.TimeoutExpired:
        return None
    if want is None:
        return None
    want = norm(want, ordered)
    bad = {}
    for name, mode, threads, memory, spill, small in configs(scale, runner.spill):
        got, err = runner.ask(f"{mode}\t{threads}\t{memory}\t{spill}\t{small}\t{sql}", timeout)
        if got is None:
            bad[name] = (kind_of(err) if err != "timeout" else "timeout", err)
            if err == "timeout":
                break
            continue
        got = norm(got, ordered)
        if got != want:
            diff = next((i for i, (a, b) in enumerate(zip(got, want)) if a != b),
                        min(len(got), len(want)))
            bad[name] = ("wrong", f"{len(got)} rows vs DuckDB {len(want)}; first difference at "
                         f"row {diff}: got {got[diff:diff + 3]} want {want[diff:diff + 3]}"[:500])
    return want, bad


def signature(family, bad):
    kinds = []
    for kind, detail in bad.values():
        if kind == "error":
            kind = "error: " + re.sub(r"\d+|'[^']*'|\"[^\"]*\"", "_", detail)[:110]
        kinds.append(kind)
    return family + " | " + " / ".join(sorted(set(kinds)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duckdb", required=True)
    ap.add_argument("--runner", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--seeds", default="0:600")
    ap.add_argument("--queries", type=int, default=40)
    ap.add_argument("--minutes", type=float, default=30)
    ap.add_argument("--families", default=",".join(FAMILIES))
    ap.add_argument("--scale", help="force small, mid or big")
    ap.add_argument("--replay", nargs=3, metavar=("SEED", "SCALE", "SQL"))
    args = ap.parse_args()
    work = os.path.abspath(args.out)
    os.makedirs(work, exist_ok=True)

    if args.replay:
        seed, scale, sql = int(args.replay[0]), args.replay[1], " ".join(args.replay[2].split())
        tables = dataset(seed, scale, work, args.duckdb)
        runner = Runner(args, tables, work)
        ordered = "ORDER BY" in sql.upper()
        result = evaluate(args, runner, tables, scale, sql, ordered)
        runner.close()
        if result is None:
            print("DuckDB refused:", duck(args, tables, sql, SCALES[scale][2])[1])
            return
        print("DuckDB:", result[0][:8])
        for name, *_ in configs(scale, ""):
            print(f"  {name:32} {result[1].get(name, 'ok')}")
        return

    first, last = map(int, args.seeds.split(":"))
    families = args.families.split(",")
    end = time.time() + args.minutes * 60
    seen, total, skipped, runs = {}, 0, 0, {}
    log = open(os.path.join(work, "failures.jsonl"), "a")
    for seed in range(first, last):
        if time.time() > end:
            break
        scale = args.scale or scale_of(seed)
        tables = dataset(seed, scale, work, args.duckdb)
        runner = Runner(args, tables, work)
        gen = Gen(random.Random(f"sql {seed} {scale}"), scale)
        n = args.queries if scale == "small" else max(1, args.queries // (2 if scale == "mid" else 4))
        for i in range(n):
            if time.time() > end:
                break
            family = families[(seed + i) % len(families)]
            sql, ordered = getattr(gen, family)()
            started = time.time()
            result = evaluate(args, runner, tables, scale, sql, ordered)
            if result is None:
                skipped += 1
                continue
            total += 1
            runs[family] = runs.get(family, 0) + 1
            if time.time() - started > 60:
                print(f"slow {time.time() - started:.0f}s seed {seed} {sql}", flush=True)
            if result[1]:
                sig = signature(family, result[1])
                seen[sig] = seen.get(sig, 0) + 1
                log.write(json.dumps({"seed": seed, "scale": scale, "family": family,
                                      "sql": sql, "sig": sig, "bad": result[1]}) + "\n")
                log.flush()
                if seen[sig] == 1:
                    print(f"NEW seed {seed} {scale}: {sig}\n  {sql}", flush=True)
        runner.close()
        if scale == "big":
            for files in tables.values():
                for f in files:
                    os.remove(f)
        print(f"seed {seed} done: {total} statements, {skipped} DuckDB refusals, "
              f"{sum(seen.values())} failing", flush=True)
    summary = {"seeds": [first, seed], "statements": total, "skipped": skipped,
               "by_family": runs, "signatures": seen}
    with open(os.path.join(work, f"summary-{first}.json"), "w") as fh:
        json.dump(summary, fh, indent=1)
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    sys.exit(main())
