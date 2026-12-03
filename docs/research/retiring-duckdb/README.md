# Retiring DuckDB as the reference

Research for #496, 2026-12-02, read-only against `main` at `c445ea5`. Nothing was built or run;
figures are quoted from the repo's own measurements, and estimates are marked as such in the notes.

## The direction

Chief, 2026-12-02: Burrmill has no external users, so DuckDB's conventions bind nothing. Break them
wherever it serves speed; only correctness binds. DuckDB leaves the workspace, bench included.

## The notes

- [01 · Correctness, convention or mimicry](01-contract-or-mimicry.md): 506 mentions in 63 files
  come to 81 behaviours, 22 correctness, 49 convention, 10 mimicry.
- [02 · The oracles in the bench](02-oracles-in-the-bench.md): 29 of the bench's 36 subcommands
  reach DuckDB; what to freeze by value, replace, move out of tree or drop, and what `Cargo.lock`
  removal touches.
- [03 · Coverage without DuckDB](03-coverage-without-duckdb.md): what CI proves on its own, six
  regressions that would pass both repos today, and an e2e proposal judged by subgraphs.
- [04 · Where parity costs speed](04-where-parity-costs-speed.md): mostly it does not.

## What it comes to

**Parity is not what keeps Burrmill behind DuckDB.** Stock datafusion-cli, with none of the parity
code, takes 14.6 s over SF10's 22 queries against DuckDB 2.0.1's 6.4 s. #384 switched checked
arithmetic, the DuckDB rules and exact sums off together, and Burrmill still trailed datafusion-cli
on Q1, Q3-Q6 and Q10-Q12 (`docs/bench/tpch-tax.md`). Dropping the conventions buys about 25 µs of
planning per small statement and about 8,500 lines of conformance code. That is worth having, but
it is simplification, not the road to beating DuckDB.

**The road to beating DuckDB runs through the scan and the planner** (04): joins planned from
statistics, Parquet decode (Q1's scan at 2.37 s of CPU against 1.28 s), a grace hash join for
spilling (#435), larger batches with a byte guard.

**Removal is cheap and safe once three things are kept** (02, 03):

1. About 264 of `dialect-parity`'s 365 statements and about 2,000 fuzz cases, frozen from DuckDB as
   answers compared by value, not text.
2. DuckDB-free oracles for what is generated: a brute-force `asof` reference beside
   `generated_folds.rs`, and `determinism` moved into `crates/burrmill`, where it always belonged.
3. TPC-H's answers frozen at SF1 and SF10, and DuckDB kept only as an outside process for timing
   (`DUCKDB=<cli>` in `duckcli.rs`), with datafusion-cli as the control.

**The e2e gap is real and separate from DuckDB** (03): the oracles that generate statements test the
owned engine, not the DataFusion `Engine` nuthatch serves; spilled aggregates and sorts are never
compared by value; nuthatch's network replays run nightly, not on the PR that moves the pin; and
only the network nest has frozen subgraph answers.

## Decisions for Chief

1. **What the `sqllogictest` gate is for.** It ratchets per-directory counts against DuckDB's own
   expected text, so every convention removed becomes a CI failure until the baseline is
   regenerated, and regenerating also swallows any real regression in the same directory. Keep it
   for the correctness directories only (about 4,500 passes), with a record-level baseline, or
   freeze that subset as Burrmill's own fixtures and stop fetching DuckDB's suite.
2. **What `/` means** between integers and decimals: DuckDB's DOUBLE, or exact.
3. **Whether strict decimals become the default.**
4. **Where a corrupt segment is noticed** once footers are read lazily, not all up front.
5. **The `/sql` encoding**: today timestamps, dates and blobs go out as duckdb-rs `Debug` text.
6. **Identifier case**, and **column names and error text**, which nuthatch keys on, so both repos
   change together.
7. **Which DuckDB syntax and functions stay** as Burrmill's own dialect; the nest views use many.

## Proposed order

1. Freeze, replace and move (02), then remove `duckdb` from `Cargo.lock`.
2. The e2e suite (03): one value-level comparison shared by both repos, judged nest slices on every
   Burrmill PR, network replays on nuthatch PRs that move the pin.
3. Settle the decisions above, then remove conventions and mimicry in order of code removed.
4. Speed as its own programme, from 04's ranking, not from parity.
