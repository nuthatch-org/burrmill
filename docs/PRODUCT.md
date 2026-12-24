# Product

How to make a product call in Burrmill. The [README](../README.md) is the full account, with the
numbers; this page is the judgement behind it.

## What it is

An embeddable analytical engine in Rust that speaks DuckDB's SQL dialect with no C++ DuckDB in it.
It ships as:

- a library (`burrmill::Engine`, feature `datafusion`), which
  [nuthatch](https://github.com/nuthatch-org/nuthatch) embeds as its only engine;
- the `burrmill` command line and shell over Parquet, CSV and JSON files;
- a browser tab (`burrmill-wasm` and `demo/`) where the file is read and queried locally.

The direction is a general-purpose engine that rivals DuckDB
([#395](https://github.com/nuthatch-org/burrmill/issues/395), open).

## Why someone picks it

In this order. A change that trades one of these for speed or convenience is the wrong change.

1. **Exact.** Integer overflow is an error, never a wrapped number.
2. **Checkable.** `--strict` decimals, `--deterministic` answers, and a `--receipt` that anyone
   holding the same files can re-check with `burrmill verify`.
3. **Safe on SQL the host did not write.** Read-only over what the host registered, under a budget
   and a deadline ([SECURITY.md](SECURITY.md)).
4. **Embeddable.** A Rust dependency, and small enough for a tab (the wasm size gate).

## Calls

- **Say where it loses.** It is slower than DuckDB today, and the README says so in its first
  paragraph. Keep the losses next to the wins.
- **Publish only what was measured**, with the DuckDB version, thread count, machine and load, and a
  transcript under `docs/bench/`. Parity is checked before any timing
  ([bench/method.md](bench/method.md)). A figure that cannot be re-measured is labelled as such.
- **No "faster than DuckDB" claim** until the overall TPC-H SF10 ratio is measured under 1.0.
  `scripts/claims-check.sh` enforces it; `docs/bench/claims-allowed.txt` holds exemptions.
- **Refuse rather than guess.** An unsupported form gets a named error and, where there is one, what
  to write instead ([sql.md](sql.md)). An error beats a plausible wrong answer.
- **DuckDB's dialect is the surface.** Where Burrmill differs, document it in
  [sql.md](sql.md) or [coming-from-duckdb.md](coming-from-duckdb.md). Whether to keep following
  DuckDB's conventions is under review ([#496](https://github.com/nuthatch-org/burrmill/issues/496));
  until that lands, follow them.
- **Privacy claims are literal.** In the tab, "Run here" sends nothing. Asking a model is optional,
  and what leaves in each mode is listed in [browser.md](browser.md). Do not describe a mode as more
  private than that page does; aggregates mode in particular does not protect single rows from a
  model that sets out to learn them.
- **Do not oversell the CLI.** The README sends readers to datafusion-cli or DuckDB for anything
  beyond strict, deterministic and receipted queries. Change that advice only with evidence.
- **Releases are 0.x**: a minor bump may break the API, a patch bump does not. Moving the DataFusion
  pin or raising the minimum Rust is a minor bump. A receipt verifies on its own release only.
- **Undecided is not decided.** Writable tables and a database file
  ([#388](https://github.com/nuthatch-org/burrmill/issues/388)) are open questions, and the trusted
  local session ([RFC-0048](rfc/RFC-0048-trusted-local-session.md)) is a draft. Do not build ahead
  of the decision.
