# Coming from DuckDB

Burrmill speaks DuckDB's SQL dialect, but the `burrmill` command line is not the `duckdb` shell.
This page is what changes in your first hour. Every command below was run against the built CLI on
the two small files made here:

    printf 'who,amount\nann,10\nbob,5\nann,7\ncy,3\n' > trades.csv
    printf 'who,age\nann,31\nbob,45\ncy,28\n' > people.csv

## Files are bound on the command line, not in SQL

In DuckDB a statement can name a file: `FROM 'trades.csv'`, `read_csv(...)`, `read_parquet(...)`.
In Burrmill the files come after the SQL, and each becomes a table named after its file stem
(`trades.csv` is `trades`); `NAME=PATH` picks the name yourself.

    $ burrmill q "SELECT * FROM trades LIMIT 2" trades.csv
    who,amount
    ann,10
    bob,5

The DuckDB spellings are refused on purpose:

    $ burrmill q "SELECT * FROM 'trades.csv'" trades.csv
    burrmill: no segments: Catalog Error: Table with name trades.csv does not exist!
    $ burrmill q "SELECT * FROM read_csv('trades.csv')" trades.csv
    burrmill: not in the admitted subset: This feature is not implemented: table function read_csv is not supported here

Why: the engine also runs SQL its host did not write, and a statement that can open a path can read
any file the process can. A quoted path is only a table name and `read_*` and `glob` are refused, so
the files a statement reads are exactly the ones the host bound ([docs/sandbox.md](sandbox.md)).

Two things to know when you bind a file:

- A Parquet path needs a directory part: write `./trades.parquet`, not `trades.parquet`, which
  fails with `No such file or directory`.
- A CSV is read into memory, out of `--memory`.

## The first hour, in burrmill

The adoption scan table this page was meant to follow is not in the repo, so the ten tasks below
are the usual first-hour DuckDB tasks, with the commands taken from `burrmill --help`.

| # | You want to | In DuckDB | In burrmill |
|---|---|---|---|
| 1 | Query a CSV | `SELECT * FROM 'trades.csv'` | `burrmill q "SELECT * FROM trades" trades.csv` |
| 2 | Query Parquet | `FROM read_parquet('t.parquet')` | `burrmill q "SELECT COUNT(*) FROM t" t=./trades.parquet` |
| 3 | See column names and types | `DESCRIBE trades` | `burrmill q "SELECT column_name, data_type FROM information_schema.columns WHERE table_name='trades'" trades.csv` |
| 4 | Preview rows | `FROM trades LIMIT 5` | `burrmill q "FROM trades SELECT who LIMIT 2" trades.csv` (`FROM`-first works) |
| 5 | Quick column stats | `SUMMARIZE trades` | `burrmill q "SELECT COUNT(*) AS n, MIN(amount) AS lo, MAX(amount) AS hi, COUNT(DISTINCT who) AS people FROM trades" trades.csv` (`SUMMARIZE` is not accepted) |
| 6 | Group and total | `SELECT ... GROUP BY ALL` | `burrmill q "SELECT who, SUM(amount) total FROM trades GROUP BY ALL ORDER BY who" trades.csv` |
| 7 | Join two files | two `read_csv` calls | `burrmill q "SELECT p.age, SUM(t.amount) AS total FROM trades t JOIN people p USING (who) GROUP BY p.age ORDER BY p.age" trades.csv people.csv` |
| 8 | Convert CSV to Parquet | `COPY ... TO 'x.parquet'` | `burrmill q "SELECT * FROM trades" trades.csv --format parquet --out ./trades.parquet` (`COPY` is refused) |
| 9 | Write JSON or CSV out | `COPY ... TO 'x.json'` | `burrmill q "SELECT * FROM trades" trades.csv --format json --out o.json` (`csv` and `arrow` too) |
| 10 | Explore interactively | `duckdb` | `burrmill trades.csv`, then `.tables`, `.schema`, `.mode csv`, `.read FILE`, `.quit` |

Tasks 3, 5, 8 and 9 show the gaps: `DESCRIBE`, `SHOW TABLES`, `SUMMARIZE`, `COPY` and `CREATE TABLE` are
refused (`statement not admitted`). The tables are read only; in the shell `.tables` and `.schema`
stand in for the first two.

## What Burrmill adds

`--strict` decimals, `--deterministic` answers, and a receipt anyone holding the same files can
re-check:

    $ burrmill q "SELECT sum(amount) FROM trades" trades.csv --deterministic --receipt r.json
    sum(amount)
    25
    $ burrmill verify r.json trades.csv
    verified: SELECT sum(amount) FROM trades
