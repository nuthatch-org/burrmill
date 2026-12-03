# The oracles in the bench, and what to freeze before they go

Part of #496. Read against `origin/main` at `c445ea5` (2026-12-02). The local `main` checkout was
75 commits behind it. The two differ in this area: `origin/main` adds `duckcli.rs`, `csv_ingest.rs`
and `json_ingest.rs` to the bench, a `DUCKDB=<cli>` path in `tpch`, and the `sqllogictest` CI job.
Line numbers below are `origin/main`'s. Nothing here was built or run; sizes are estimates from
the code.

## Summary

- Every link to the `duckdb` crate is in `crates/burrmill-bench`, which has 36 subcommands plus a
  default run; 29 of those reach a `duckdb::Connection`. Nothing else in the workspace links it. That includes
  `fuzz/`, `burrmill-cli`, `burrmill-wasm` and the sqllogictest harness. The CLI and wasm
  mentions are copy and API names (`Engine::duckdb_spellings`); they belong to doc 01's
  contract-or-mimicry sort, not to this one.
- **The sqllogictest work (#427-#429) does not need DuckDB linked.** `docs/bench/sqllogictest.sh`
  fetches DuckDB's `test/sql` at `v2.0.1` as data and runs it through
  `crates/burrmill/examples/sqllogictest`. It survives as is. What changes is what a "wrong" record
  means once DuckDB is not the reference. That question belongs to doc 05.
- **`determinism` never touches DuckDB.** It lives in the bench only because the fuzz grammar does.
  Move the grammar and the task into `crates/burrmill`.
- **Freeze three things, compared by value:** most of the `dialect-parity` corpus, a seeded slice
  of `fuzz`, and the TPC-H SF1 answers. **Replace `asof`** with a brute-force reference, as
  `generated_folds.rs` does for folds. **Replace `reach-parity` and `error-parity`** with
  hand-written library tests: nuthatch no longer uses the DuckDB walk they compare against, but it
  still calls `inspect::base_tables` and still keys its hints on Burrmill's error wording.
- **Drop the presentation-convention cases**, per the owner's brief: `encode-parity` whole, and
  about 46 of the 365 `dialect-parity` statements (`printf`/`format`, `to_json`, `typeof`,
  `information_schema`, `strftime`). Pinning them would hold Burrmill to DuckDB's formats after the
  point of choosing to diverge.
- **Move the performance comparisons** (`tpch`, `csv-ingest`, `json-ingest`, `dialect-latency`) to
  DuckDB run from outside the workspace. Three of the four already have a `DUCKDB=<path to the
  CLI>` path. `dialect-latency` cannot use it: the CLI's `.timer` reports to the millisecond, and
  #348's statements take microseconds.
- **Drop the rest:** the real-nest parity commands, the slice-1 gate, `gen`, `cast`, `slt`,
  `duckdb-gaps`, `scan-parity`, `rewrite-parity`, the probe commands, and the DuckDB arms of `serve`
  and `df-fold`. Their decisions are made, their outputs are already recorded in `docs/bench/` or
  in unit tests, or they measured nuthatch's old DuckDB embedding.
- Removing `duckdb` and `arrow58` takes about 56 packages out of the active graph, `rkyv` 0.7 out
  of the lock, 7 advisory ignores and 2 licences out of `deny.toml`, and the `bench` CI job's
  reason to exist.

## How the frozen answers should compare

The owner's brief (2026-12-02): there are no external users, and Burrmill may diverge from DuckDB
on conventions (NULL ordering, formats, syntax) for speed. So a frozen answer is a set of
**values**, not a byte string.

Every parity suite today compares DuckDB's answer through nuthatch's JSON encoder
(`encode_parity.rs:68` `nuthatch_rows`, used by `dialect-parity`, `fuzz`, `asof`, `tpch`,
`engine-views`). That encoder pins column names, `"18.0000"` against `18.0`, HUGEINT as a string,
and DuckDB's `Debug` text for timestamps. A freeze that records those strings would freeze the
conventions along with the values. The freeze tool should read DuckDB's Arrow output instead
(`query_arrow`) and write one normalised form, and the test should put Burrmill's Arrow answer
through the same normaliser:

- columns by position, names dropped;
- exact numbers (integers, DECIMAL, HUGEINT) as an exact rational with trailing zeros removed, so
  `1.50` and `1.5` are equal but a different type that changes the value is not;
- floats compared with a relative tolerance (1e-12), NaN equal to NaN, `-0.0` equal to `0.0`;
- temporal values as UTC microseconds since the epoch, with dates as day numbers;
- text and bytes verbatim, NULL as its own value;
- rows as a sorted multiset, unless the statement orders by every column it returns (the rule
  `fuzz.rs` already applies). Ties in an ordered result are still a multiset within the tie;
- a refusal recorded as `refused`, with no message (message wording is covered below, under
  `error-parity`).

The bundled crate is DuckDB 1.5.4 (`=1.10504.0`, `crates/burrmill-bench/Cargo.toml:19`), and every
parity count in `docs/progress-log.md` is against the 1.5 line. Freeze from it, with
`TZ=UTC` set in the process as `main.rs:109` sets it (never `SET TimeZone`; see
`docs/upstream/duckdb-cast-comparison-null-constant.md`). Record the version in each fixture
file's header.

## Inventory

`B` = the `burrmill-bench` binary. "At run time" says whether DuckDB is needed live or whether its
answers could be recorded once.

| Subcommand or task | Where | Compares | Inputs | DuckDB at run time? | Frozen size | Fate |
|---|---|---|---|---|---|---|
| `dialect-parity` | `dialect_parity.rs:606` | 365 statements on DuckDB (views built as nuthatch built them) and `Engine`, answers through nuthatch's JSON, byte for byte; 18 `KNOWN` | fixed corpus `:15-423` over a 3-table, 10-row fixture built in code `:510` | no; the fixture and corpus are fixed | ~150-300 KB of normalised JSONL | FREEZE ~264 by value, DECIDE ~55, DROP ~46 (below) |
| `dialect-latency` | `dialect_parity.rs:673` | warm p50 per statement under 1,000 rows, Burrmill against DuckDB | the same corpus | yes, timing | none | MOVE (#348) |
| `duck-eval`, `duck-names`, `duck-keywords` | `dialect_parity.rs:798`, `:770`, `:785` | probes: DuckDB's answer, column names, keyword list | ad hoc | yes, but their outputs are already committed | none | DROP |
| `encode-parity` | `encode_parity.rs:137` | Burrmill's JSON encoder against nuthatch's DuckDB-era `value_to_json`, on DuckDB's own batches | 15 queries plus 2 nested refusals, all literals | yes; it encodes DuckDB's batches | ~30 KB | DROP |
| `error-parity` | `error_parity.rs:111` | the class nuthatch's `sql_errors::enrich` would pick from each engine's message | 14 bad queries over a 2-row fixture | no | 14 lines | REPLACE with a library test |
| `reach-parity` | `reach_parity.rs:166` | `inspect::reach` against nuthatch's old walk over `json_serialize_sql` | 46 statements `:117` | no | ~5 KB | REPLACE with a library test |
| `refs-parity [nest]` | `reach_parity.rs:305` | `inspect::refs` and `base_tables` against DuckDB's AST nodes | 46 + 8 CTE-scope statements, optionally a nest's views | no for the corpus | ~6 KB | REPLACE (corpus); DROP the nest arm |
| `scan-parity <nest>` | `scan_parity.rs:57` | `Engine::parquet_scans` against a scan count from DuckDB's `EXPLAIN (FORMAT JSON)` | a real nest's views | yes, and only meaningful against DuckDB's planner | none | DROP |
| `fuzz` | `fuzz.rs:1028` | generated SQL on DuckDB and `Engine`, multiset rows, outcomes counted by class | typed grammar `Gen`, `SEED`, `CASES` (2,000), 120-row fixture from `Rng(7)` `:58` | no, if SQL text and fixture are frozen | ~2-5 MB for 2,000 cases; digest answers over 50 rows | FREEZE a slice, REPLACE the generator's role with metamorphic checks |
| `asof` (yatr `asof`) | `fuzz.rs:1353` | generated `ASOF [LEFT] JOIN` on DuckDB and `Engine`, multiset rows | `asof_case` `:1411`, data inline as `VALUES`, `CASES` 3,000 | no | ~6-9 MB for 3,000; ~1 MB for 300 | REPLACE with a reference; freeze 300 as a check on the reference |
| `determinism` (yatr `determinism`) | `fuzz.rs:1220` | Arrow IPC bytes across 1-32 threads and three layouts | the fuzz grammar, `CASES` 10,000 | **never used** | none | KEEP, relocate into `crates/burrmill` |
| `tpch` | `tpch.rs:174` | 22 TPC-H queries, answers then times; DuckDB bundled or `DUCKDB=<cli>` | `tpchgen-cli` Parquet in `DIR` | timing yes; answers no | SF1 ~1.5 MB (Q16 is 18k rows; digest it) | MOVE timing to the CLI; FREEZE SF1 answers |
| `csv-ingest` | `csv_ingest.rs:72` | one statement over every column, then read time, against `read_csv` | generated CSV, `BYTES` | timing yes | one row | MOVE (CLI path exists) |
| `json-ingest` | `json_ingest.rs:82` | the same against `read_ndjson`/`read_json` | generated NDJSON | timing yes | one row | MOVE; needs a CLI path, which it lacks |
| default (slice-1 gate) | `main.rs:302`, `oracles.rs:30` | the owned fold against DuckDB and DataFusion at parity, then times | `fixture.rs` synthetic nest | yes | none | DROP the DuckDB arm |
| `df-fold MODE=duck` | `main.rs:418` | the 6.3 memory gate's DuckDB arm | a fixture dir | yes | none | DROP the arm |
| `nest` | `main.rs:670` | the fold on a real nest against DuckDB, by phase | a real nest | yes | none | DROP |
| `gen` | `main.rs:1015` | generated folds three ways: fold, DuckDB, reference | `generate.rs` | yes | none | DROP; `tests/generated_folds.rs` already has the reference |
| `cast` | `main.rs:1108` | `TRY_CAST(text AS HUGEINT)` edge literals, printed | fixed list | yes | none | DROP; decided (ROADMAP 2.1a), values in `wide.rs`/`fastcast.rs` tests |
| `slt` | `main.rs:1164` | `crates/burrmill/tests/slt/*.slt` on DuckDB at 1, 2, 7 segments | 2 hand-computed files | yes | none | DROP; the files run on Burrmill in `cargo test` |
| `duckdb-gaps` | `main.rs:1306` | reproduces duckdb#24081 (parallel `SUM(HUGEINT)` wrap) | fixed | yes | none | DROP; written up in `docs/upstream/duckdb-hugeint-parallel-wrap.md` |
| `views` | `views.rs:39` | fold sub-queries of a nest's views against DuckDB, timed | a real nest | yes | none | DROP |
| `engine-views <nest>` | `engine_views.rs:87` | every authored view, whole, as a multiset of nuthatch JSON rows | a real nest (`~/1165-corpus`, `~/scratch/gan-portable` on the ThinkPad) | no, against a fixed copy | one line per view (name, rows, digest), a few KB, kept off the repo | FREEZE off-repo, then DROP for doc 03's subgraph check |
| `engine-sql`, `rewrite-parity` | `engine_views.rs:471`, `:636` | SQL files and portable rewrites on both engines | a real nest | yes | none | DROP; phase 1b is done |
| `df-views` | `df_views.rs:949` | every view on DataFusion and DuckDB: parses, plans, agrees, time | a real nest | yes | none | DROP the DuckDB arm |
| `serve`, `serve-views` | `serve.rs:177`, `:285` | concurrency sweep; `duck_shared` is nuthatch's old mutex-guarded embedding, `duck_multi` DuckDB's own model | fixture or nest | yes | none | DROP the DuckDB arms, keep `burrmill` |
| `engine-analyze`, `engine-explain`, `host-scan`, `shapes`, `inspect`, `explain`, `fold` | various | Burrmill only | | no | | untouched |

### `dialect-parity`: what to freeze, what to drop, what to decide

It is the largest store of DuckDB semantics in the repository. It grew from 36 statements at 6.5
(`8fffa1c`) to 365, and nearly every round in `docs/progress-log.md` adds the cases for that day's
fixes (`dialect-parity` 107/107 "with the fuzz finds pinned", then 119, 165, 194, 241, 273 ...).
It is effectively the regression set for every DuckDB-shaped fix in `crates/burrmill/src/df`.

The buckets below come from a keyword pass over the corpus, so the counts are approximate; the
freeze PR should sort the cases one by one.

- **DROP, about 46: presentation.** `printf` and `format` (19), `to_json` (21), `typeof` (4),
  `information_schema` (4), `strftime`, and column-name cases such as `SELECT 1 AS a, 2 AS a`.
  Each one pins how DuckDB spells an answer, not which answer it is. The owner's brief says these
  may diverge, so freezing them would make every deliberate divergence look like a regression. If a
  function stays (say `printf`), Burrmill's own unit tests pin its output, as Burrmill's own choice.
- **DECIDE, about 55: semantic conventions.** These are cases where DuckDB's answer is one
  defensible choice among several: `7 / 2` is 3.5 and `//` is integer division; `CAST(2.5 AS
  BIGINT)` rounds half away; `CAST('0x1F' AS BIGINT)` reads hex; `1 = true`; `DATE + integer`;
  `round` on DECIMAL; `unhex`/`from_hex`; default NULL ordering. Freeze them by value, but tag each
  with the convention it pins (`convention: integer-division`, ...), so a deliberate change deletes
  the tagged fixtures in the same PR rather than failing them. Which of these are contract is doc
  01's call. The issue names NULL ordering and decimal text as contract; the brief loosens NULL
  ordering.
- **FREEZE by value, about 264: semantics.** Sums, averages and counts over `_dec` columns; the
  10^38 band and `TRY_CAST` to HUGEINT and DECIMAL (#42, #44, #63); joins, `IS DISTINCT FROM`,
  `IN` with NULLs, `count(DISTINCT (a, b))`, windows with `IGNORE NULLS`, `UNION` versus `UNION
  ALL`, the #47 window-over-cross-join shape, and identifier case-folding (the issue's "alias
  binding" contract). These are where a wrong answer would hide.
- **`KNOWN`, 18 (`:426`): freeze nothing from DuckDB.** 15 are Burrmill refusing by name (`PIVOT`,
  `GLOB`, `COLUMNS()`, `strptime`, ...) and should be refusal assertions in a library test, if
  `df_functions` does not already have them. Two are #42/#44's 10^38 band, where DuckDB's answer is
  the one Burrmill deliberately does not give. One is the DuckDB 1.5 timezone bug; its frozen
  DuckDB answer would be wrong.
- **Both refuse:** record `refused`.

Where it goes: a `crates/burrmill/tests/dialect_frozen.rs` under `--features datafusion`, which
builds the same 10-row fixture (`dialect_parity.rs:510`, deterministic and in code) and reads a
`tests/frozen/dialect.jsonl` of `{sql, ordered, tag?, values | refused}`.

### `fuzz`: freeze a slice, and stop needing an oracle for new cases

This is the suite that found the most. The 2026-09-25 entry in `docs/progress-log.md` ("nine
faults, three of them silent wrong answers") records `TRY_CAST('0xa' AS BIGINT)` as NULL,
`EXCEPT ALL`/`INTERSECT ALL` behaving as set operations, a hex exact-sum bug, `avg` typing, and
signedness. Later rounds took the stricter count from 127 to 0 and found a DuckDB bug
(`docs/upstream/duckdb-cast-comparison-null-constant.md`). Its value lies in **new** seeds finding
new shapes. A frozen slice keeps only the shapes already found.

- FREEZE: 2,000 cases over two seeds, SQL text and normalised answer, together with the 120-row
  fixture written as Parquet (tens of KB) so a change to `Gen` or `Rng` cannot silently change what
  the fixture holds. Keep the existing outcome classes (`DESIGNED`, `DESIGNED-EXACT`,
  `OVERFLOW-ORDER`, `FLOAT-ORDER`) as recorded tags, because `widened` (`fuzz.rs:929`) reran DuckDB
  to decide them and that cannot happen after removal.
- REPLACE, for new seeds: Burrmill has DataFusion's optimiser now, so the textbook metamorphic
  oracles apply again (the reason `generated_folds.rs` gave for not using them, "Burrmill has one
  plan shape", no longer holds). Ternary logic partitioning (`Q` equals `Q WHERE p UNION ALL Q
  WHERE NOT p UNION ALL Q WHERE p IS NULL`), NoREC (an optimised filter against the same predicate
  as a projected boolean), plus the layout and thread invariance `determinism` already checks. These
  find wrong answers without saying what the right one is, which is the property a DuckDB-free
  fuzzer needs. They cannot catch a misconception shared by every plan (`generate.rs:5-12` makes
  the same point); the frozen slice and the dialect fixtures are what cover that.

### `asof`: a reference, not a freeze

`asof_case` (`fuzz.rs:1411`) generates the data before it renders the SQL: under 25 trades, under
25 prices with unique `ts`, an equality key or none, and one of four inequalities. The nearest-row
rule is about 40 lines over those vectors: for each left row, the matching right row with the
closest `ts` that satisfies the inequality; NULL keys and NULL `ts` never match; `LEFT` keeps
unmatched rows with NULLs. That is the `generated_folds.rs` pattern and runs in `cargo test`. #357
recorded what the DuckDB comparison caught at the time: flipping the nearest-row direction broke
1,463 of 3,000 cases, and dropping the derived-table span fix broke 723. Freeze 300 DuckDB cases
once, to check the reference itself agrees with DuckDB, then let the reference carry new seeds.

### `error-parity` and `reach-parity`: nuthatch is the consumer now

nuthatch dropped DuckDB in #1626 and depends on Burrmill at a pinned rev (`nuthatch/Cargo.toml:145`).

- It still classifies errors by wording: `src/main.rs:852` keys on `"Table with name "`, and
  `src/serve.rs` tests on `Referenced column`. Burrmill reproduces that wording
  (`crates/burrmill/tests/df_engine.rs:943`). The 14 cases in `error_parity.rs:69` with their
  expected class from `classify` (`:33`) make a self-contained library test; DuckDB adds nothing
  to it. If nuthatch moves to structured error kinds, drop the test and the wording mimicry with it.
  History: 11/14 classes at 6.4 (`f50f66b`), then 14/14.
- It no longer walks `json_serialize_sql`; it calls `burrmill::inspect::base_tables`
  (`nuthatch/src/engine_burrmill.rs:761`, `src/folds.rs:242`). The 46 reach statements and 8 CTE
  scopes, several of them security cases (`read_csv('/etc/passwd')`, `glob`, quoted paths,
  `ATTACH`, `COPY`), become expected verdicts in `inspect.rs`'s tests. It already has 16 tests,
  6 touching `read_csv`/`passwd`. History: 38/46 identical and 8 stricter at 6.7 (`35be4bf`).

### `determinism`: already free of DuckDB

`fuzz.rs:1220` builds only `burrmill::Engine`s and compares IPC bytes. #354 says it found one
planner bug (`SanityCheckPlan` at 2 threads). It needs `Gen` and the fixture writer, both in
`fuzz.rs`. Move them to `crates/burrmill/tests/support/` (or a `dev-dependencies`-only module),
make `determinism` a `--release` integration test or keep it as a yatr task pointing there, and
`tests/df_deterministic.rs` stays as the quick version.

### The performance comparisons, from outside

`duckcli.rs` (#414) already runs DuckDB as a CLI process, reads its answers back through a Parquet
file the CLI writes, and parses `.timer`. That is a DuckDB-free build: the CLI is an external
binary, like `DFCLI`. So `tpch` and `csv-ingest` can drop the bundled arm today; `json-ingest` needs
the same `DUCKDB` branch. The bundled crate is pinned to 1.5 anyway, and #432, #433 and #435 are
framed against 2.0.1 through the CLI.

`dialect-latency` (#348's done-when: p50 at or below DuckDB's for statements under 1,000 rows) does
not fit the CLI: `.timer` prints to the millisecond and these statements run in hundreds of
microseconds. The choices are a small crate outside the workspace (its own `Cargo.lock`, not a
member, so `cargo deny` and `Cargo.lock` never see it) that links `duckdb` and times in process,
or the Python `duckdb` package with `time.perf_counter_ns`. Doc 04 should pick one.

TPC-H answers should be frozen anyway: SF1 from `tpchgen-cli` at a pinned version, 22 normalised
answers with Q16's 18k rows as a digest, so `tpch` can check Burrmill with no DuckDB present. The
TPC-H kit's own qualification answers are an alternative source, independent of DuckDB.

## What has to change for `duckdb` to leave `Cargo.lock`

1. `crates/burrmill-bench/Cargo.toml:19` `duckdb`, and `:20-22` `arrow58` with its comment. Also
   `:33` `sqllogictest`, which only `slt_against_duckdb` (`main.rs:1164`) uses; the library's own
   `sqllogictest` dependency for the example stays.
2. The bench's code: `oracles.rs` `duckdb`; all of `encode_parity.rs`, `error_parity.rs`,
   `reach_parity.rs`, `scan_parity.rs`, `views.rs`; the DuckDB halves of `dialect_parity.rs`,
   `fuzz.rs`, `engine_views.rs`, `df_views.rs`, `serve.rs`, `tpch.rs`, `csv_ingest.rs`,
   `json_ingest.rs`; and in `main.rs` the arms at `:148-158`, `:194`, `:202`, `:207`, `:213-224`,
   `:225-226`, `:232`, `:249-250` and their functions. `fuzz::duck_rows` and
   `encode_parity::nuthatch_rows` are shared by `tpch`, `asof`, `engine_views` and `fuzz`; they go
   last. Rough scale: about 250 lines of the bench's sources mention DuckDB.
3. `yatr.toml:135` `asof` (becomes a library test, or the task points there), `:141`
   `determinism` (moved), `:54` `bench-lint` desc ("which builds a bundled DuckDB"). `bench-lint`
   can stay in `ci` (`:197`); without libduckdb-sys it is cheap.
4. `.github/workflows/ci.yml:91-118`: the `bench` job exists to keep the bundled DuckDB build off
   the library's critical path (`:91` comment). Fold `bench-lint` into the `lint` job or keep the
   job and drop the comment.
5. `deny.toml:10-16`: the seven `RUSTSEC-2026-03xx/04xx/05xx` ignores marked "libduckdb-sys build
   script"; `:34` `CDLA-Permissive-2.0` and `:35` `ISC`, used only by `webpki-roots`, `ring`,
   `rustls-webpki` and `untrusted` on DuckDB's `reqwest` path (checked against `cargo metadata` at
   `271a4c6`; recheck at the PR); `:44` the "Two Arrows (the bench's DuckDB pins 58)" comment, after
   which `multiple-versions` may be able to go from `warn` to `deny`.
6. `Cargo.lock`: by `cargo tree --prune duckdb --prune arrow@58.4.1`, these leave the active graph:
   `duckdb`, `libduckdb-sys`, the eleven `arrow-*` 58.4.1 crates, `reqwest`, `hyper`,
   `hyper-util`, `hyper-rustls`, `rustls`, `ring`, `webpki-roots`, `tower`, `tower-http`, `zip` 6,
   `tar`, `rust_decimal`, `strum`, `hashlink`, `cast`, `vcpkg` and about 30 more, 56 in all.
   `rkyv` 0.7 and `rkyv_derive` leave the lock too, since `rust_decimal` is the only crate naming
   them.
7. `AGENTS.md` task table: `yatr agents --write` after the `yatr.toml` edits (`agents-check` fails
   until then).
8. Docs that run or describe the dropped commands: `README.md:211` and `:242-243` (claims
   `burrmill-bench slt` and `gen` against DuckDB), `:382-387` (the command list), `ROADMAP.md`
   rows 2.1 and 2.3, `docs/bench/method.md`, `docs/bench/run-gate.sh`, `docs/bench/sweep.sh`,
   `docs/bench/tpch.md`, `csv-ingest.md`, `json-ingest.md`, `crates/burrmill-bench/tpch/README.md`,
   the root `Cargo.toml:3-4` comment, the `burrmill-bench` manifest's header comment (`:9-12`), and
   `crates/burrmill/tests/slt/cast_and_overflow.slt:34-44` (the `skipif duckdb` block and its pointer
   to `duckdb-gaps`). The `crates/burrmill/src` comments that cite `duck-eval`/`duck-names`/
   `duck-keywords` (`df/duckfns.rs:2`, `df/fastcast.rs:314`, `df/names.rs:5`, `df/wide.rs:271`,
   `df/generated/duckdb_keywords.rs:2`) describe how committed values were measured. They stay
   true as history, but `duckdb_keywords.rs` says "generated"; once the generator is gone it is a
   static table, and whether quoting should follow DuckDB's keyword list at all is a doc 01
   question.
9. Not needed: `fuzz/` (its own lock has no DuckDB), `burrmill-cli`, `burrmill-wasm`, the
   sqllogictest harness and CI job.

## Order

1. Write the normaliser and the freeze command while DuckDB is still linked: `B freeze dialect`,
   `B freeze fuzz`, `B freeze asof`, `B freeze tpch DIR=...`. Commit the fixtures and the tests that
   read them, green on Burrmill. Run `engine-views` once more on the ThinkPad corpora and keep the
   digests beside them.
2. Land the library tests that replace `error-parity`, `reach-parity`/`refs-parity` and `asof`, and
   move `determinism`.
3. Give `json-ingest` a CLI path; settle where `dialect-latency` lives (doc 04).
4. Delete: the code in step 2 of the list above, then the manifest lines, `deny.toml`, CI, yatr,
   `AGENTS.md`, docs. The check: `grep -c duckdb Cargo.lock` is 0 and `yatr run --agent ci` is
   green.
