# Design

How to make an architecture call in Burrmill. This is an index of the rules; the detail is where
each one links. [README, "What it is"](../README.md#what-it-is) describes the layers,
[`docs/rfc/`](rfc/) records designs (an RFC may be a draft or unbuilt), and
[ROADMAP](../ROADMAP.md) records where measurement overruled them.

## Shape

- **Rent the planner and executor, own what DataFusion gets wrong for an indexer.** The engine
  (`crates/burrmill/src/df/`, one file per rule) is DataFusion plus Burrmill's rules: checked
  arithmetic, DuckDB's dialect, missing plan shapes, the catalogue.
- **The owned operator is swapped in only where its answer provably equals DataFusion's**, and
  `EXPLAIN` shows it.
- **`burrmill::inspect` answers what a statement reaches**, on the parsed AST, failing closed.

## Dependencies and crates

- `burrmill`'s default features are pure Rust: no DuckDB, no DataFusion, no C++. DataFusion is
  behind the `datafusion` feature, as component crates, not the umbrella crate.
- DuckDB and the umbrella DataFusion live only in `burrmill-bench` (`publish = false`), so neither
  can reach a shipped graph. The bench unifies extra DataFusion features into `burrmill`, so test a
  consumer on `burrmill` alone.
- `burrmill-ingest` never depends on the engine, and its wasm32 graph has no C.
- `burrmill-arith` has no dependencies and no `unsafe`, is `no_std` and never allocates. Its sources
  also build under Rattle ([its README](../crates/burrmill-arith/README.md)).
- `burrmill-wasm` does no network; the page does the HTTP.
- The DataFusion crates are pinned exactly (`crates/burrmill/Cargo.toml`); their types are in the
  public API.
- Two crates are vendored with local changes. [vendor/README.md](../vendor/README.md) records each
  change and what a DataFusion bump must carry over; update it with any edit there. One is a
  `[patch]`, which does not reach nuthatch.
- A new dependency must pass `deny.toml`: allowed licences, known sources, no wildcard versions. An
  advisory ignore carries its reason.

## Answers

- **Exact or refused**, on both layers. A rewrite, pushdown or fused operator must not turn a
  refusal into a number or a wrong row.
- **Same answer however the data is laid out**: segment split and thread count must not change it.
  In deterministic mode this is the contract ([sql.md](sql.md), `generated_determinism`).
- **A plan rule changes speed, never the answer.** Prove it against a reference that does not share
  the code: a generated oracle, `tests/slt/`, sqllogictest, or DuckDB through `burrmill-bench`.
- **The hot and cold seam never double-counts or drops a row** (COR-1, `tests/cor1_seam.rs`).

## Resources

- What holds memory is charged to the pool; a statement over budget is refused or spills, it does
  not grow. What is outside the pool is listed in [sandbox.md](sandbox.md).
- Long work checks the statement's token, so a deadline and a cancel reach it.
- wasm32 is a real target: one thread, no native-only runtime, a size gate. A build that compiles
  for wasm32 has not been shown to run there; the browser tests show that.

## Performance

- Measure first, against the previous build as well as DuckDB, interleaved, with parity checked
  before timing ([bench/method.md](bench/method.md)). Record it in
  [progress-log.md](progress-log.md), newest first, including the null results.
- CI's commands live in `yatr.toml`, and GitHub actions are pinned by commit SHA.
