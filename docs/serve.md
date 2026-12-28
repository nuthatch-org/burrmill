# `burrmill serve`

The tables of a directory, nest or file list over Arrow Flight SQL and the Postgres wire protocol.
Both are behind cargo features of `burrmill-cli`, off by default; the library is the same without
them.

    cargo install --path crates/burrmill-cli --features flight,pg
    burrmill serve data/

    burrmill serve [--flight ADDR] [--pg ADDR] [--trusted] [--timeout SECONDS]
                   [--max-result-bytes BYTES] [--max-connections N] [--strict]
                   [--header | --no-header] [--threads N] [--memory BYTES] [NAME=]PATH...

With neither address, Flight SQL listens on `127.0.0.1:32010` and Postgres on `127.0.0.1:5432`; with
one, only that protocol listens. Paths name tables as they do for `burrmill q`.

**There is no authentication and no TLS.** Anyone who can reach a port reads every table. Listening
off loopback prints a warning; put a proxy that authenticates in front of it.

## Sandbox and trusted

By default the engine is opened as [sandbox.md](sandbox.md) says a host of untrusted SQL must open
it:

| | Sandbox | `--trusted` |
|---|---|---|
| `EXPLAIN` | refused | answers |
| Deadline on a statement | `--timeout`, 30 s | none |
| Largest answer | `--max-result-bytes`, 32 MiB | none |

In both, one engine serves every connection, so `--memory` (4 GiB), `--threads` and the engine's
first-come admission bound all statements together. There is no spill directory. At most
`--max-connections` (64) statements run or wait at once, and as many Postgres connections are open.
An answer is held whole until it is sent, outside `--memory`.

Describing or preparing a statement plans it without running it, and that planning has no deadline;
the engine's bounds on a statement's size and shape are what hold it.

## Clients

Checked on 2026-12-23 with TPC-H Q1 and Q6 over generated data, answers identical to `burrmill q`:

| Client | Protocol |
|---|---|
| ADBC Flight SQL driver (Python) | Flight SQL |
| psycopg 3, text and binary results | Postgres |
| PostgreSQL JDBC 42.7.4, the driver DBeaver uses | Postgres |

`crates/burrmill-cli/tests/serve.rs` holds the same comparison with `tokio-postgres` and arrow-rs's
Flight SQL client.

**DBeaver itself has not been tried.** There is no `pg_catalog` or `information_schema` of
PostgreSQL's shape, so a tool that lists schemas and tables through them (the JDBC driver's
`getTables` and `getSchemas` do) gets an error instead of a tree. Flight SQL clients list the tables.

## What is different from PostgreSQL

The SQL is Burrmill's (DuckDB's spelling), not PostgreSQL's. Nothing can be written. `BEGIN`,
`COMMIT` and `ROLLBACK` are accepted and mean nothing; `SET extra_float_digits`,
`application_name`, `client_min_messages` and `client_encoding` to UTF-8 are accepted and change
nothing; any other `SET` is refused. `SHOW` answers `server_version`, `server_encoding`,
`client_encoding`, `standard_conforming_strings`, `transaction_isolation` and `search_path`.

One statement a message. Parameters are `$1`, `$2`; one whose type the client does not declare is
text. Lists and structs arrive as text. Cancel requests stop the statement, as does a client that
disconnects. `--deterministic` and receipts are not offered.

Over Flight SQL: queries and prepared statements with one row of parameters, and the catalog,
schema, table, table type and server info calls. Tables are listed as `burrmill.main.<name>`.
