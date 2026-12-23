# Burrmill

**SQL in DuckDB's dialect over Parquet, CSV and JSON files, on your machine or in a browser tab, in
pure Rust with no C++ in the binary. Integer arithmetic that errors on overflow instead of
wrapping, strict decimals on request, with `--deterministic` one
answer whatever the thread count and file layout, receipts that name every input file, and a sandbox for SQL from strangers with a
[written threat model](docs/sandbox.md). It is slower than DuckDB today; see
[docs/bench/tpch.md](docs/bench/tpch.md).**

It is a query engine you can use as the `burrmill` binary, a Rust library or a
[browser page](https://burrmill-demo.vercel.app), and the one inside
[nuthatch](https://github.com/nuthatch-org/nuthatch) since 4.1.0, where DuckDB used to be.

## Against DuckDB and datafusion-cli

Each cell links to its measurement in [docs/bench/](docs/bench/). The rows are particular
statements and runs, dated there, not a survey of either tool. The demo serves the same table as
`compare.html`.

<!-- compare:begin -->
| | Burrmill | DuckDB 2.0.1 | datafusion-cli 55.2.0 |
|---|---|---|---|
| **Where Burrmill differs** | | | |
| `10000000000 * 10000000000` | [refuses](docs/bench/three-engines.md#integer-overflow-in-a-product) | [refuses](docs/bench/three-engines.md#integer-overflow-in-a-product) | [wraps to `7766279631452241920`](docs/bench/three-engines.md#integer-overflow-in-a-product) |
| `SUM` past the largest `BIGINT` | [`9223372036854775808`](docs/bench/three-engines.md#integer-overflow-in-a-sum) | [`9223372036854775808`](docs/bench/three-engines.md#integer-overflow-in-a-sum) | [wraps to `-9223372036854775808`](docs/bench/three-engines.md#integer-overflow-in-a-sum) |
| `DECIMAL` 1 / 3 | [`--strict` refuses](docs/bench/three-engines.md#decimal-division) | [`0.3333333333333333`](docs/bench/three-engines.md#decimal-division) | [`0.333333`](docs/bench/three-engines.md#decimal-division) |
| Distinct answers from a `DOUBLE` sum in 30 runs, threads and file layout varied | [1](docs/bench/three-engines.md#one-answer-at-any-thread-count-and-layout) | [25](docs/bench/three-engines.md#one-answer-at-any-thread-count-and-layout) | [4](docs/bench/three-engines.md#one-answer-at-any-thread-count-and-layout) |
| A receipt someone else can re-check | [`--receipt`, `verify`](docs/bench/three-engines.md#receipts) | [none in `--help`](docs/bench/three-engines.md#receipts) | [none in `--help`](docs/bench/three-engines.md#receipts) |
| SQL that names a file it was not given | [refuses](docs/bench/three-engines.md#sql-that-names-a-file) | [reads it; refuses with `enable_external_access=false`](docs/bench/three-engines.md#sql-that-names-a-file) | [reads it](docs/bench/three-engines.md#sql-that-names-a-file) |
| SQL that writes a file | [refuses](docs/bench/three-engines.md#sql-that-writes-a-file) | [writes it](docs/bench/three-engines.md#sql-that-writes-a-file) | [writes it](docs/bench/three-engines.md#sql-that-writes-a-file) |
| Engine for a browser tab, `.wasm` gzipped | [6.9 MB](docs/bench/three-engines.md#size-in-a-browser-tab) | [8.1 MB (DuckDB-Wasm)](docs/bench/three-engines.md#size-in-a-browser-tab) | [none measured](docs/bench/three-engines.md#size-in-a-browser-tab) |
| **Where Burrmill loses** | | | |
| TPC-H SF10, 21 of 22 queries, 8 threads, total | [16.1 s](docs/bench/tpch.md#totals-394) | [5.7 s](docs/bench/tpch.md#totals-394) | [12.6 s](docs/bench/tpch.md#totals-394) |
| TPC-H SF1, 22 queries, 8 threads, total | [2.4 s](docs/bench/tpch.md#totals-394) | [0.9 s](docs/bench/tpch.md#totals-394) | [1.7 s](docs/bench/tpch.md#totals-394) |
| TPC-H SF10 Q21 | [refused at 2 GiB without a spill directory](docs/bench/tpch.md#sf10) | [744 ms, no budget set](docs/bench/tpch.md#sf10) | [2,060 ms, no budget set](docs/bench/tpch.md#sf10) |
| `COUNT`, `SUM`, `MAX` over a 1 GB CSV, best of 3 | [1,206 ms](docs/bench/three-engines.md#reading-a-1-gb-csv) | [608 ms](docs/bench/three-engines.md#reading-a-1-gb-csv) | [462 ms](docs/bench/three-engines.md#reading-a-1-gb-csv) |
| `CREATE TABLE` | [refuses](docs/bench/three-engines.md#creating-a-table) | [creates it](docs/bench/three-engines.md#creating-a-table) | [creates it](docs/bench/three-engines.md#creating-a-table) |
| `HUGEINT` 2^127 - 1 | [refuses (38 digits)](docs/bench/three-engines.md#the-widest-hugeint) | [answers](docs/bench/three-engines.md#the-widest-hugeint) | [no `HUGEINT` type](docs/bench/three-engines.md#the-widest-hugeint) |
| Binary, Linux x86_64 | [89.6 MB](docs/bench/release-size.md) | [74.3 MB](docs/bench/release-size.md) | [95.4 MB (2026-11-17, when Burrmill's was 80.8)](docs/bench/cli-size.md) |
<!-- compare:end -->

More losses, and the detail behind these, are under
[where it loses](#what-it-does-not-do-and-where-it-loses). For work that needs none of the first
group, DuckDB or datafusion-cli is the better tool.

## Try it

**Install the `burrmill` binary:**

    curl -fsSL https://raw.githubusercontent.com/nuthatch-org/burrmill/main/install.sh | sh

This fetches the prebuilt archive for your platform from
[GitHub Releases](https://github.com/nuthatch-org/burrmill/releases), checks it against the release's
`SHA256SUMS`, and puts `burrmill` in `~/.local/bin` (`BURRMILL_INSTALL_DIR` changes that,
`BURRMILL_VERSION=vX.Y.Z` picks a release). The archives and `SHA256SUMS` can also be downloaded by hand
from the Releases page; on Windows that is the way. What each download weighs, next to DuckDB's CLI, is
in [docs/bench/release-size.md](docs/bench/release-size.md). To build from source instead:

    git clone https://github.com/nuthatch-org/burrmill && cd burrmill
    cargo install --path crates/burrmill-cli

Either way, `burrmill --version` checks it is installed: it prints `burrmill X.Y.Z, datafusion N`, the
same string a receipt records as its `engine`.

**In a browser tab, with nothing to install:** [burrmill-demo.vercel.app](https://burrmill-demo.vercel.app).
Drop a CSV, JSON or Parquet file and query it as table `t`. The file is read and queried inside the tab:
typing a statement and pressing **Run here** sends nothing anywhere. Asking a model to write the SQL is
optional, needs your own key or a local model, and sends only what [docs/browser.md](docs/browser.md)
lists. The page is `demo/` in this repo.

**Over Parquet, CSV and JSON files:** `burrmill` is worth
having for three things datafusion-cli and DuckDB do not do: `--strict` decimals, `--deterministic`
answers, and `--receipt` for an answer anyone holding the same files can re-check with
`burrmill verify`. For anything else either of them is the better tool.

A first query, over a file you make:

    printf 'who,amount\nann,10\nbob,5\nann,7\ncy,3\n' > trades.csv
    burrmill q "SELECT who, SUM(amount) AS total FROM trades GROUP BY who ORDER BY who" trades.csv

which prints

    who,total
    ann,17
    bob,5
    cy,3

A file named directly becomes a table named after its stem: `trades.csv` is `trades`, and `my.parquet`
is `my`. `NAME=PATH` picks the name yourself. The same answer, from Parquet, with a receipt:

    burrmill q "SELECT * FROM trades" trades.csv --format parquet --out ./my.parquet
    burrmill q "SELECT who, SUM(amount) AS total FROM my GROUP BY who ORDER BY who" ./my.parquet --receipt r.json
    burrmill verify r.json ./my.parquet
    burrmill q "SELECT COUNT(*) FROM t" t=./my.parquet

`verify` prints `verified: ` and the statement.

Coming from DuckDB? [docs/coming-from-duckdb.md](docs/coming-from-duckdb.md) lists what changes.

More forms:

    burrmill q "SELECT who, SUM(amount) FROM trades GROUP BY who" data/ --receipt r.json
    burrmill q "SELECT COUNT(*) FROM a JOIN b USING (id)" a.csv b.ndjson
    burrmill q "SELECT COUNT(*) FROM people" 'people*.parquet'

A path with `*`, `?` or `[` is a glob (quote it): the files it matches, all of one format, are one
table named after the pattern without its glob characters (`people`), or by `NAME=PATTERN`.

Each `.parquet` file in a directory is a table named after it, each subdirectory one table of
everything beneath, `NAME=PATH` names one outright; `--format csv|json|parquet|arrow`. A file
named on the command line ending `.csv` is read as CSV, and one ending `.json`, `.ndjson` or `.jsonl`
as JSON (an array of objects, or one object after another), by the tab's reader, so each column is
typed as the tab types it. Such a file is held in memory, out of `--memory`, a JSON file up to
1 GiB. A CSV is read on `--threads`, a batch every 4 MiB: a 1 GB CSV reads in 1.4 to 1.9 s on 8
threads at the default `--memory`, where DuckDB 2.0.1's `read_csv` takes 0.8 to 1.1 s, on a busy
machine ([docs/bench/csv-ingest.md](docs/bench/csv-ingest.md)). A short or long row, a quote never closed, a cell
its column's type does not read, or JSON that does not parse is refused at its row (from 1, after the header) or line, and column. A CSV's first row is its header when a column under it is not text, or when every cell in it is a plain identifier (letters, digits and `_`, no repeats) over text; `--header` and `--no-header` say which, as DuckDB's `header=` does. A receipt names the file
by its bytes, as it does a Parquet file. Directories are still read for Parquet only. The browser tab's reader refuses a Parquet file with a
list or map column; `burrmill` over a Parquet file reads such columns.

**As a shell:** `burrmill` with no command, or `burrmill data/ events.ndjson`, opens a prompt over
the tables those paths name, with history (`~/.burrmill_history`, or `$BURRMILL_HISTORY`). A
statement runs once a line ends it with `;`, so it may span lines. `.tables` and `.schema [TABLE]`
read `information_schema`; `.mode table|csv|json`, `.timer on|off`, `.read FILE`, `.help` and
`.quit` do what they say. The banner and the `sandbox>` prompt name the session's trust and budget:
every session is a sandbox, SELECT only over the tables opened, under `--memory` and `--threads`.
Ctrl-C cancels the statement running and returns to the prompt; at the prompt it clears the line,
and Ctrl-D leaves. With stdin not a terminal, `burrmill data/ < script.sql` runs the script with no
prompt, prints each answer, carries on past an error and exits 1 if there was one.

**Over chain data:** Burrmill is what answers `nuthatch sql`, so the
[nuthatch quickstart](https://github.com/nuthatch-org/nuthatch#readme) is the way to run it over sealed
segments. As a library it is `burrmill::Engine`.

**As a library:** the crates.io release is old (0.1.0), so depend on the release tag. In `Cargo.toml`:

```toml
burrmill = { git = "https://github.com/nuthatch-org/burrmill", tag = "v0.5.7", features = ["datafusion"] }
```

then

```rust
use std::path::Path;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = burrmill::Engine::builder()
        .csv(Path::new("trades.csv"), "trades")
        .open()?;
    engine.set_strict_decimals(true);
    let batches = engine.sql("SELECT who, SUM(amount) AS total FROM trades GROUP BY who ORDER BY who")?;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    println!("{rows} rows");
    Ok(())
}
```

`.parquet(path, table)` and `.json(path, table)` open those files the same way.
`crates/burrmill/examples/parquet_dir.rs` is that as a program. Without `datafusion` the crate is the
owned fold path alone, which is not a SQL engine on its own.

Versions are 0.x, so a minor bump (0.1 to 0.2) may break the API and a patch bump does not. DataFusion
is pinned exactly and its types are in the API (`register_scalar_udf`), so moving the pin is a minor
bump. A receipt names the version that made it, so it verifies on that release only; CHANGELOG
says when a release also moves an answer in `corpus/receipts`. The minimum
Rust is `rust-version` in `Cargo.toml`, 1.95 today; raising it is a minor bump too. The Parquet source
is DataFusion's with one change, vendored as `burrmill-parquet-source` (`vendor/README.md`); nothing
needs a `[patch]` to get it.

## Status

Status, 2026-10-02: **the migration is done.** nuthatch 4.1.0 ships with Burrmill as its only engine,
DuckDB is out of its tree and its lockfile, and all six production nests run on it. Gate 1 of
[RFC-0044 Amendment 2](docs/rfc/RFC-0044-burrmill.md) was taken as passed on 2026-09-26: every
authored view of a real production nest byte-identical, the memory
gate as nuthatch would run it, the larger build footprint accepted as the price of taking DuckDB's
C++ out of nuthatch. Phase 2, the engine trait, shadow mode and the cutover, ran in nuthatch from
2026-09-26 to 2026-10-02; its tick lists are in
[docs/research/replacing-duckdb/migration.md](docs/research/replacing-duckdb/migration.md). What a
week of production then showed is under [where it loses](#what-it-does-not-do-and-where-it-loses).
The measurements behind every number here are in [docs/progress-log.md](docs/progress-log.md),
newest first, with transcripts under [docs/bench/](docs/bench/). nuthatch pins a revision of this
repo in its `Cargo.toml`, so a change here reaches a nest only when that pin moves.

Since then, to 2026-11-11: day pruning through a join's range condition (#68), exact `SUM` and `AVG`
over `DOUBLE` (#77), the budgeted batch at 2,048 rows rather than 128 (#112), a bound on computed
values (#122), the engine in a browser tab (#106), untrusted CSV ingest and the demo page (#128), and
CI with a supply-chain check (#35, #206). RFC-0046, partial state over sealed history, is a design
with nothing built. The progress log has each with its figures.

## What it is

Five crates. `burrmill` is the engine and is what nuthatch embeds; `burrmill-ingest` turns an
untrusted CSV into Arrow under counted budgets, with no engine dependency; `burrmill-wasm` puts ingest
and the engine in a browser tab for the `demo/` page; `burrmill-size` links them for the wasm size
probes; `burrmill-bench` holds the oracles and harnesses. `fuzz/` fuzzes ingest's CSV reader.

The `burrmill` crate has two layers.

**The engine** (`burrmill::Engine`, feature `datafusion`) is DataFusion 55 as the host planner and
executor, with Burrmill owning the parts DataFusion gets wrong for an indexer:

- **`CheckedArithmetic`**: every sum, product and cast in a plan is rewritten to refuse on overflow
  instead of wrapping, exact through CTEs, joins and windows, `TRY_CAST` tainted and its sums made
  exact through unions and negation (`tests/df_checked.rs`).
- **DuckDB's dialect**: authored views are DuckDB SQL and stay that way. Integer literals are fitted
  as DuckDB fits them (`UBIGINT - 1` stays `UBIGINT`), casts round as DuckDB's do (half to even from a
  float, half away from a decimal), `DECIMAL` to `DOUBLE` reproduces two DuckDB roundings that arrow
  does correctly, `HUGEINT` is `DECIMAL(38,0)`, `list_reduce` is DuckDB's, list comprehensions and
  `IS DISTINCT FROM` parse as DuckDB parses them, and identifiers resolve without case.
- **Plan shapes DataFusion lacks**: a range join for `x >= start AND x <= until` (DataFusion runs it
  as a nested loop), top-per-group, a distinct split, shared repeated subqueries, DuckDB's
  `MoveConstants`, correlated subqueries decorrelated by key, and repartitions removed where the
  scans beneath read under 4 MiB.
- **`FoldSubstitution`**: where a plan contains the signed-union `GROUP BY` an indexer's balance
  rebuilds are made of, the owned operator below is swapped in, provably equal, visible in `EXPLAIN`.
  Under a budget its aggregation is charged to the pool; under a budget with a spill directory it
  is not swapped in, since DataFusion's aggregate can spill where the fold could only refuse.
- **A catalogue that knows the nest and nothing else**: `Engine::open_nest` reads the seal manifest,
  offers `_dec` and `_overflow` beside every wide column as nuthatch does, and registers no table
  factory and no file function. An unconfigured DataFusion `SessionContext` will read `/etc/hosts`.
  [docs/sandbox.md](docs/sandbox.md) is the threat model for SQL a host did not write: the
  configuration it needs, what each refusal rests on, the corpus of attempts CI refuses, and the
  gaps.

**The operator** (`burrmill::Burrmill`, the default build) is the vectorised partitioned fold that
the RFC began with: arrow for the format and kernels, parquet-rs for decode, checked `i128`
arithmetic, eight threads per query, a FIFO admission gate. It runs alone for the shapes it admits
and inside the engine's plans for everything else.

**The parser role** (`burrmill::inspect::reach`, default build) is nuthatch's allowlist and
reachability rules on sqlparser's AST, failing closed.

**Reference.** [docs/sql.md](docs/sql.md) lists the DuckDB forms `Engine` admits and the ones it
refuses by name, with what to write instead; [docs/browser.md](docs/browser.md) describes the tab.
[llms.txt](llms.txt) points a coding agent at both. `Engine::open_segments` and `open_nest` read
`<table>-<hash>.parquet`: the text before the last hyphen is the table, and a `.parquet` file with no
hyphen is skipped. Any other Parquet is opened by name with `Engine::builder().parquet(path, table)`,
or `parquet_store(store, prefix, table)` for a bucket: every `.parquet` file beneath, `key=value`
directories as columns, pruned by statistics and partition values as segments are.

## Correctness and speed

**Against which DuckDB.** TPC-H and the 1 GB CSV were re-measured on 2026-11-25 against DuckDB
2.0.1, the current release, on the same machine and at the same thread counts as before
([docs/bench/tpch.md](docs/bench/tpch.md), [docs/bench/csv-ingest.md](docs/bench/csv-ingest.md)):
at 8 threads Burrmill takes 1.74x (Q14) to 5.26x (Q17) DuckDB 2.0.1's time on TPC-H at SF10, and
2.0x to 2.5x on the CSV. The nest figures below are against DuckDB 1.5.4, the version nuthatch
carried, and are not re-measured: nuthatch no longer has DuckDB, and the nest harnesses run the
bench's bundled 1.5.4. Sirius is DuckDB 2.0.1's extension that runs supported queries on NVIDIA
GPUs, on Linux with CUDA 12.8 or newer only. Burrmill's comparison is CPU against CPU, on hardware
a laptop has, and no Sirius numbers were measured: this machine's GPU, an RTX 2000 Ada laptop
part, has a driver for CUDA 12.4.

**Speed in production.** Through nuthatch's `/sql` on the allocations nest's real dashboard statements (`sql_sweep_over_a_nest`
on a copy, 2026-10-01), Burrmill at two sessions of 2 GB and eight threads served 11, 26 and 28 qps at
1, 4 and 8 clients where DuckDB 1.5.4 at four sessions of 256 MB served 29, 112 and 123: **about
2.5x DuckDB 1.5.4's time a statement**, p99 about 620 ms against 128 to 184. On the QoS nest, Lodestar's eight
one-day statements took 3.2 to 4.1 s against DuckDB 1.5.4's 0.6 to 0.7, because a date range arriving
through a join was not pushed to the scan and Burrmill read every segment where DuckDB read the
day's. `RangeBounds` (#68, 2026-10-04) now bounds the probe scan by the join's build-side extremes,
and on a QoS copy the kittiwake one-day statements went from 7 to 11 s to 1.1 to 1.6 s, 47 of 5.32K
row groups read. Byte-identical throughout, and the engine's memory limit holds; the swap was not made for speed.

**Re-measured on 2026-11-11, in process.** Nuthatch no longer carries DuckDB, so the `/sql` sweep
cannot be repeated. These are `engine-sql` over the ThinkPad's gate copies: one client, warm medians
of five, DuckDB 1.5.4 bound as nuthatch bound it and at eight threads, the box under a load average of 60
to 110 (`docs/bench/host-scan-statements-thinkpad-2026-11-11.txt`). Over the allocations dashboard's
75 statements (6,753 segments, Burrmill at 2 GB and eight threads) Burrmill's median is 555 ms
against DuckDB 1.5.4's 1,616, the sum 102 s against 243, and Burrmill's time is lower on 65. Over the QoS day
set's nine (14,913 segments, four threads) Burrmill at 2 GB answers all nine, the six heavy ones in
2.7 to 5.4 s against DuckDB 1.5.4's 4.1 to 5.4. At the nest's own 704 MB, with no spill directory, it
refuses four of the nine, and the two heavy ones it answers take 6.2 and 7.1 s against DuckDB
1.5.4's 4.0 and 4.7; before #269 charged a scan for the segments it holds, it refused two to four. Answers
match but for float sums in the last digit, which DuckDB does not repeat between runs either.

**Exact.** Integer overflow returns an error, never a wrapped number, on both layers. The owned fold
refuses when an intermediate partial sum leaves `i128`; the engine's `CheckedArithmetic` makes the
same promise on DataFusion's plans, where stock DataFusion silently wraps
(`SELECT 10000000000 * 10000000000` is `7766279631452241920`, and as of August 2026 there is no core
flag to stop it: #17539, #14771, #20034). DuckDB errors on `HUGEINT` overflow but not watertight: in
the 1.5 line a `SUM` over two files on two threads returns `i128::MIN` for a true `MAX + 1`
([duckdb#24081](https://github.com/duckdb/duckdb/issues/24081), fixed on `main` after 1.5.5;
`burrmill-bench duckdb-gaps` reproduces it). The differential fuzzer also found a DuckDB wrong answer
nobody had reported, a text comparison against a `TIMESTAMPTZ` cast dropping every row once the
session's zone has been consulted, written up in
[docs/upstream/](docs/upstream/duckdb-cast-comparison-null-constant.md) and not yet filed.

**Closed.** The owned path resolves table names against a positive allowlist and registers no
file-I/O function at all: `read_parquet('/etc/passwd')` has nowhere in the grammar to parse to. The
engine refuses anything but `SELECT` at the surface, registers no table factories, and had
`input_file_name()` removed after a path leak (6.2). `reach` agrees with nuthatch's own walk over
DuckDB on 38 of 46 security-corpus statements and is stricter on the other 8, never looser
(`burrmill-bench reach-parity`).

## How it is checked

The confidence comes from running both engines on the same statements, not from reading either.

- **`burrmill-bench fuzz`**: SQL drawn from a typed grammar over awkward data, run on DuckDB and on
  the engine, answers compared as multisets. `CASES=<n> SEED=<n>`; a difference is reported with the
  seed that reproduces it (`SEED=<n> CASES=1 PRINT=1`), and `SQL=<query>` runs one statement. It
  found nine faults in Burrmill on its first day, three of them silent wrong answers, then a
  DataFusion wrong answer on subqueries used as predicates, then the two DuckDB findings above. The
  last runs: 25,000 cases on five seeds, 8,000 on four, 6,000 on three, each with no differing answer
  (`docs/bench/fuzz.txt`).
- **Parity harnesses**, all against DuckDB: `dialect-parity` 273/273 statements, `encode-parity`
  17/17 (nuthatch's JSON, byte for byte), `error-parity` 14/14 (nuthatch's error classes),
  `reach-parity` 38/46 identical and 8 stricter, `rewrite-parity <nest> <views-dir>` for a rewritten
  view against its original.
- **The memory gate**: `examples/hosted_fold`, the fold in a binary shaped like nuthatch after the
  swap, **241 to 245 MB peak RSS at 989,690 groups** against the 256 MB gate, DuckDB 1.5.4 at 572
  to 598 MB on the same fold (`docs/bench/memory-gate-thinkpad-2026-09-25.txt`). The bench binary reads 20 MB
  higher because it links DuckDB and the umbrella crate as oracles, and their code pages count.
- **The generated fold corpus** (`burrmill-bench gen`, `tests/generated_folds.rs`) and the `.slt`
  files, which run against Burrmill in `cargo test` and against DuckDB with `burrmill-bench slt`.

## What it does not do, and where it loses

Said plainly, because a README that implies otherwise is the thing this project is against.

- **The binary is bigger and the build is not faster.** On a nuthatch-shaped consumer, same machine,
  32 jobs (`docs/research/replacing-duckdb/probes/footprint6/results/burrmill.txt`): querying test
  binary 495 MB against DuckDB 1.5.4's 162, release binary 112 MB against 41, `target/` 4.76 GB against
  3.27, clean test build 84 s against 77, incremental 1.8 s against 1.1. DuckDB is one C++ archive compiled once; DataFusion is
  dozens of crates whose generic operators are instantiated per type into every test binary. The
  footprint is accepted; the build time is [burrmill#7](https://github.com/nuthatch-org/burrmill/issues/7).
- **Slower than DuckDB on every TPC-H query**, 1.74x (Q14) to 5.26x (Q17) at SF10 and 8 threads as
  measured on 2026-11-25; per-query work since is recorded under the tables
  ([docs/bench/tpch.md](docs/bench/tpch.md)).
- **ClickBench.** On the full `hits.parquet` on 2026-12-21, at 2 GiB, Burrmill refused 8 of the 43
  statements (six out of memory, two for `strlen`), and 23 of the 28 whose answers matched in order
  took longer than in DuckDB 2.0.1, Q30 by 27.97x ([docs/bench/clickbench.md](docs/bench/clickbench.md)).
- **Small queries.** An eight-row view runs eighteen DataFusion operators. `lodestar_disputes` is
  0.80x DuckDB 1.5.4 after the small-input rule, and the worst ratio on the nest.
- **`HUGEINT` stops at 38 digits.** `DECIMAL(38,0)` reaches 10^38 - 1 where DuckDB's reaches
  2^127 - 1, and widening it would change the type of every HUGEINT column nuthatch plans. A `CAST`
  of a value between refuses (#42), and so does a `TRY_CAST` whose value is read, from text (#44) or
  from a DOUBLE or FLOAT (#63), rather than answer a NULL DuckDB would not give. Its `IS [NOT] NULL`
  and its `SUM` answer as DuckDB does, the sum exactly while the total fits 38 digits.
  No real nest has produced one. A value wider than that is written `DECIMAL(p, s)` up to
  `p = 76`, which DuckDB does not have: it round-trips, adds and multiplies exactly or refuses
  (`tests/df_decimal76.rs`).
- **What DuckDB computes and Burrmill refuses, by design**: a `SUM` over a `TRY_CAST` that DuckDB
  answers by dropping what did not fit. The fuzzer counts these separately and they are allowed.
- **What Burrmill computes and DuckDB refuses**: `TIMESTAMPTZ + INTERVAL` and a `TIMESTAMPTZ` to
  `DATE` cast, which nuthatch's DuckDB, built without ICU, will not do.
- **Slower per statement in production**, as measured on 2026-10-01 and 02: about 2.5x DuckDB 1.5.4's
  time through `/sql` on the allocations nest, and 4.5 s against 0.7 for the QoS nest's eight one-day
  statements. The QoS cause, a day range through a join side not reaching the scan, is fixed by
  `RangeBounds` (#68) for a collect-left join that drops unmatched probe rows; a partitioned join,
  an outer probe side or a float comparison still reads every segment. Neither figure can be taken
  again as it was, since nuthatch has no DuckDB to serve beside. In process on 2026-11-11 Burrmill's
  time on the allocations statements was lower than DuckDB 1.5.4's, and level with DuckDB 1.5.4 on the QoS day set at 2 GB
  (above). What QoS is owed now is memory rather than pruning: at 704 MB without a spill directory
  it refuses four of the nine day statements and runs the heavy ones it answers at about 1.5 times
  DuckDB 1.5.4's time, and no session keeps a large table's footers between statements, since the nest's
  take 341 MB and a 704 MB budget's cache holds 88 (RFC-0047 §3).
- **More memory per session.** The allocations nest's dashboard refuses 12 or 13 of its statements
  at 1 GB and 18 at 768 MB, so nuthatch runs it at two sessions of 2 GB and eight threads where
  DuckDB had four of 256 MB. The engine's limit holds; what glibc then kept of a whole-day statement's
  freed pages took the QoS nest to 7 GB resident, and nuthatch answers that with jemalloc on Linux
  (nuthatch#1628), not with a change here.
- **Planning cost on deep views.** A query that plans through about thirty views takes 42 to 47 s in a
  release build; nuthatch's `graph` CI job went from 13 minutes on DuckDB to 45 on a runner, and its
  router tests carry a ten-times allowance under `cfg!(test)`. The time sits in DataFusion's physical
  planning (`equivalence::properties`, `Statistics`), and is the engine's to recover.
- **Spilling joins.** Under a budget with a spill directory, a hash join whose build side may not
  fit is planned as a sort-merge join, which can spill, and TPC-H Q21, refused at SF10 under 2 GiB,
  answers at SF10, SF30 and SF100 (#383, docs/bench/tpch.md). The whole QoS view that at 512 MB
  spilled past 2 GB or ran to the 600 s wall has not been run again since.
- **The owned operator alone runs 0 of 65 real statements.** Every fold sub-plan in the workload
  admits (8/8), but each sits inside a CTE or a join, so whole statements run on the engine.
- **No redb `HotTip`.** The hot/cold seam holds under concurrent seal (COR-1), but the only tip is
  in-memory (roadmap 3.4).
- **DataFusion joins do not yield to cancellation** (apache/datafusion#19358). Burrmill checks the
  statement's token on every join's output and in every join filter instead, and a cross,
  nested-loop or hash join under an aggregate stops within 100 ms of its deadline
  (`tests/df_host.rs`, docs/upstream/datafusion-join-cancellation.md). Work inside one operator that
  passes neither, such as building a large hash table, still runs to its end.
- **4.2c is still owed**: the earliest `views` bench gave DuckDB no `parquet_metadata_cache`, worth
  about 9% on the curation fold. The Gate 1 harnesses set DuckDB up as nuthatch does; the old
  synthetic sweep has not been re-run with it.
- **Seven of the allocations nest's views had to be rewritten** to run here (`ASOF`, `LATERAL` and
  list lambdas; of these `LATERAL` and lambdas answer now and `ASOF` still fails as a syntax error), each
  compared whole against its original on DuckDB before the engine changed (23/23, `lodestar_indexer_ledger` 1,678,525 rows). They are on the nest's main
  (graph-allocations-nest#28). Two more (`lodestar_delegator_stakes`, `lodestar_delegators`) run
  unchanged.

## Layout

    crates/burrmill          the library. Default build: arrow, parquet, rustc-hash, rayon,
                             hashbrown, sqlparser. Feature `datafusion` adds the engine: about
                             sixteen datafusion-* component crates pinned =55.2.0, tokio,
                             object_store. No DuckDB. No C++. `src/df/` holds the engine and its
                             rules, one file each.
    crates/burrmill/examples hosted_fold: the memory gate in a Burrmill-only binary.
    crates/burrmill-ingest   untrusted CSV to Arrow under counted budgets. No engine, no C, builds
                             for wasm32. The engine's builder reads CSV and JSON with it.
    crates/burrmill-wasm     the browser tab's package: ingest, the engine, and the checks on what
                             a model is sent and answers, in schema, aggregates and pseudonymised
                             modes. The page does the HTTP.
    crates/burrmill-size     the wasm size probes' binaries (docs/bench/*-wasm.txt).
    crates/burrmill-cli      the burrmill binary: strict, deterministic, receipted queries over
                             Parquet, CSV and JSON files (docs/bench/cli-size.md).
    crates/burrmill-bench    publish = false. Both oracles (DuckDB, the umbrella DataFusion) live
                             here, so neither can reach the shipped graph. Note it lends the crate
                             DataFusion features by unification; test a consumer on burrmill alone.
    docs/progress-log.md     every measurement, newest first
    docs/research/replacing-duckdb  the investigations, plan.md, and migration.md with the tick lists
    docs/upstream            bugs found in DuckDB, DataFusion and nuthatch, drafted for filing
    docs/bench               transcripts the numbers above are quoted from
    docs/rfc                 RFC-0044 to RFC-0047
    demo/                    the browser page over burrmill-wasm, offline once loaded
    fuzz/                    cargo-fuzz targets for burrmill-ingest, in their own workspace
    corpus/                  ingest's CSV corpus, and the receipts a release must not move

## Running Gate 1

```sh
# Every authored view of a real nest on both engines: parity as a multiset of nuthatch JSON rows,
# then warm timings. Read-only; nothing is written to the nest.
cargo run -p burrmill-bench --release -- engine-views /path/to/nest

# One view's plan on both engines, or one SQL file.
cargo run -p burrmill-bench --release -- engine-analyze /path/to/nest lodestar_epochs
cargo run -p burrmill-bench --release -- engine-sql /path/to/nest query.sql

# A rewritten view against its original, both on DuckDB, then Burrmill against DuckDB.
cargo run -p burrmill-bench --release -- rewrite-parity /path/to/nest /path/to/views

# All 22 views served to 1, 4, 16 and 32 clients on both engines.
cargo run -p burrmill-bench --release -- serve-views /path/to/nest

# The memory gate, as nuthatch would run it (Linux, for the /proc split).
cargo run -p burrmill --release --example hosted_fold --features datafusion /path/to/nest/segments

# Stock DataFusion on the same nest, the control.
cargo run -p burrmill-bench --release -- df-views /path/to/nest
```

Set `TZ=UTC` in the environment before any of these, as nuthatch's hosts do; the harnesses take
DuckDB's zone from it and never `SET TimeZone`, because doing so switches on the DuckDB bug above.

## Checking it is right

```sh
# Differential fuzzing against DuckDB. A difference prints the seed that reproduces it.
CASES=5000 SEED=7 cargo run -p burrmill-bench --release -- fuzz
SEED=7 CASES=1 PRINT=1 cargo run -p burrmill-bench --release -- fuzz
SQL="SELECT substr('10', -3, 2)" cargo run -p burrmill-bench --release -- fuzz

# The parity harnesses.
cargo run -p burrmill-bench --release -- dialect-parity
cargo run -p burrmill-bench --release -- encode-parity
cargo run -p burrmill-bench --release -- error-parity
cargo run -p burrmill-bench --release -- reach-parity

# Generated fold cases against DuckDB, and the .slt corpus pointed at DuckDB.
CASES=3000 cargo run -p burrmill-bench --release -- gen
cargo run -p burrmill-bench --release -- slt

# Where the two engines' casts disagree, printed; DuckDB's HUGEINT wrap, reproduced.
cargo run -p burrmill-bench --release -- cast
cargo run -p burrmill-bench --release -- duckdb-gaps

# The seal-layout canary against a real nest; more generated cases; one case again.
BURRMILL_NEST=/path/to/nest/segments cargo test --test seal_layout -- --nocapture
BURRMILL_CASES=5000 cargo test --test generated_folds
BURRMILL_SEED=1234 cargo test --test generated_folds
```

`cargo test` runs the fast half of this on every invocation.

## Running the slice 1 gate

The owned operator's original gate, "at most 1.0x DuckDB at exact parity under 256 MB peak RSS at
eight threads", still runs and still passes: 0.38 to 0.87x across fourteen configurations, 199 to
218 MB at 989,690 groups depending on the stage.

```sh
ROWS=2000000 SEGMENTS=100 REPEATS=5 cargo run -p burrmill-bench --release
ROWS=2000000 SEGMENTS=100 ADDRS=1000000 REPEATS=5 cargo run -p burrmill-bench --release
BREAK_PARITY=1 cargo run -p burrmill-bench --release      # the guard must refuse; no RESULT line
ORDER=burrmill_first cargo run -p burrmill-bench --release # page-cache order is a confound
cargo run -p burrmill-bench --release -- inspect /path/to/nest/segments
cargo run -p burrmill-bench --release -- explain /path/to/nest/segments
cargo run -p burrmill-bench --release -- nest /path/to/nest/segments <table-prefix>
cargo run -p burrmill-bench --release -- serve <fixture-dir>
```

A real-nest ratio that is mostly fixed cost is not printed as a number; the field reads
`UNSAFE_fixed_duck=NNpct` instead (`docs/bench/method.md`).

## Licence

MIT OR Apache-2.0.
