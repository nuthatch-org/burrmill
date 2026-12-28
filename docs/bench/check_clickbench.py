"""Check the fastest warm CSVs from #634 against DuckDB 2.0.1.

Run in the clickbench.py output directory with duckdb on PATH, the report's
clickbench-trials.csv (or trials.csv or fresh results.jsonl), queries.sql and hits.parquet.
Run with --test for just the small, offline comparator tests.
"""
import csv
import hashlib
import json
import re
import subprocess
import sys
import unittest
from collections import Counter
from pathlib import Path


def check(rows, peers, offset=0, limit=10):
    """peers maps (first rank, last rank, projected row) to available copies."""
    if len(rows) != limit:
        raise ValueError(f"expected {limit} rows, got {len(rows)}")
    remaining = peers.copy()
    for position, row in enumerate(rows, offset + 1):
        for key in remaining:
            lo, hi, value = key
            if lo <= position <= hi and value == row and remaining[key] > 0:
                remaining[key] -= 1
                break
        else:
            raise ValueError(f"no available copy at rank {position}")


class ComparisonTest(unittest.TestCase):
    # OFFSET skips one peer, LIMIT drops another. 'a' occurs in both groups.
    peers = Counter({(1, 3, 'a'): 1, (1, 3, 'b'): 2,
                     (4, 5, 'a'): 1, (4, 5, 'c'): 1})

    def test_legal_windows(self):
        for rows in ('aba', 'bac', 'bbc'):
            check(rows, self.peers, 1, 3)

    def test_invalid_windows(self):
        for rows in ('abX', 'bca', 'aac', 'ab', 'abca'):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                check(rows, self.peers, 1, 3)


def duckdb(sql):
    return subprocess.check_output(
        ['duckdb', '-no-agent', '-csv', '-c', sql], text=True)


def reference(query, candidates):
    body, order, skip = re.fullmatch(
        r'(.*) ORDER BY (EventTime|c DESC|PageViews DESC) LIMIT 10(?: OFFSET ([0-9]+))?;',
        query).groups()
    offset = int(skip or 0)
    # Q25 orders by an unprojected column. Epoch seconds preserve its order.
    if order == 'EventTime':
        body = body.replace('SELECT SearchPhrase', 'SELECT SearchPhrase, EventTime')
    names = [f'v{i}' for i in range(len(candidates[0]))]
    columns = ', '.join(names)
    aliases = columns + (', EventTime' if order == 'EventTime' else '')
    # Keep CSV text exact (including large IDs). Restrict the returned rows
    # only AFTER ranking, since even millions of groups can tie for first.
    values = ','.join('(' + ','.join("'" + v.replace("'", "''") + "'" for v in row)
                      + ')' for row in set(candidates))
    projected = ', '.join(f'{name}::VARCHAR AS {name}' for name in names)
    sql = f"""
        SET threads=8; SET memory_limit='2GiB';
        CREATE VIEW hits AS SELECT * REPLACE
          (DATE '1970-01-01' + EventDate::INT AS EventDate) FROM 'hits.parquet';
        WITH answers AS ({body}),
        positions({aliases}, lo, hi) AS (
            SELECT *, rank() OVER w, count(*) OVER w
            FROM answers WINDOW w AS (ORDER BY {order} RANGE BETWEEN
                                      UNBOUNDED PRECEDING AND CURRENT ROW)
        ), ranked AS (SELECT {projected}, lo, hi FROM positions)
        SELECT lo, hi, {columns}, count(*) FROM ranked
        SEMI JOIN (VALUES {values}) wanted({columns}) USING ({columns})
        WHERE hi > {offset} AND lo <= {offset + 10}
        GROUP BY ALL;
    """
    result = csv.reader(duckdb(sql).splitlines(keepends=True))
    next(result, None)
    return offset, Counter({(int(lo), int(hi), tuple(row)): int(n)
                            for lo, hi, *row, n in result})


def main():
    if duckdb('SELECT version();').splitlines()[-1] != 'v2.0.1':
        sys.exit('Expected DuckDB v2.0.1')
    source = Path('queries.sql').read_bytes()
    if hashlib.sha256(source).hexdigest() != '274ffe1c4f83baad2fc177bbb6773bbdab0db779faeb2970de8cc531292a5dc6':
        sys.exit('Expected queries.sql from ClickBench ff9725fc')
    queries = source.decode().splitlines()
    log = Path('clickbench-trials.csv')
    if log.exists() or Path('trials.csv').exists():
        with (log if log.exists() else Path('trials.csv')).open() as stream:
            trials = list(csv.DictReader(stream))
    else:
        with Path('results.jsonl').open() as stream:
            trials = [dict(query=t['q'], engine=t['engine'], trial=t['trial'],
                           ms=t['seconds'] * 1000, exit=t['code'])
                      for t in map(json.loads, stream)
                      if 'trial' in t and t.get('phase', 'warm') == 'warm']
    unexplained = []
    for q in (22, 25, 32, 39, 40, 41, 42):
        answers = {}
        for engine in ('B', 'D'):
            best = min((t for t in trials if int(t['query']) == q and t['engine'] == engine
                        and int(t['trial']) and not int(t['exit'])), key=lambda t: float(t['ms']))
            with open(f"{q}-{engine}-{best['trial']}.csv", newline='') as stream:
                reader = csv.reader(stream)
                next(reader)
                answers[engine] = list(map(tuple, reader))
        b, d = answers['B'], answers['D']
        if q == 22:
            # A count of -1 is impossible, even within a tie.
            corrupt = [(*b[0][:-1], '-1'), *b[1:]]
        offset, peers = reference(queries[q-1], b + d + (corrupt[:1] if q == 22 else []))
        try:
            check(d, peers, offset)
            check(b, peers, offset)
        except ValueError as error:
            unexplained.append(q)
            print(f'Q{q} failed: {error}', flush=True)
            continue
        if q == 22:
            try:
                check(corrupt, peers, offset)
            except ValueError:
                print('Q22 rejected the deliberately wrong count')
            else:
                sys.exit('Q22 accepted the deliberately wrong count')
        kind = 'tie permutation' if Counter(b) == Counter(d) else 'boundary tie'
        if b == d:
            kind = 'identical'
        print(f'Q{q} passed: {kind}', flush=True)
    print('Unexplained:', unexplained or 'none')
    return bool(unexplained)


if __name__ == '__main__':
    if sys.argv[1:] == ['--test']:
        unittest.main(argv=sys.argv[:1])
    sys.exit(main())
