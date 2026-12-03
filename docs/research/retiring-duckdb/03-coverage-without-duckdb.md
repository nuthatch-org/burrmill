# 03. Coverage without DuckDB

Issue #496, third item: what CI proves today without DuckDB, and the end-to-end gap against real
nests judged by subgraphs. Read and grep only, on 2026-12-02. Nothing was built or run.

Trees read:

- burrmill `c445ea5`
- nuthatch `7846cd2c` for the tests
- nuthatch `origin/main` `4fe15f14` for its Burrmill pins and CI tiers

## Summary

- **Burrmill's per-PR CI never links DuckDB.** `yatr ci` runs `cargo test -p burrmill` on both
  graphs, the CLI, the wasm tab and the reader. It also runs a new `sqllogictest` job (#386), which
  reads DuckDB's own `test/sql` at `v2.0.1` as data and runs it against `Engine`. Only
  `burrmill-bench` links DuckDB, and CI only lints it (`ci.yml:91-121`). Every bench parity suite,
  `tpch` and `asof` is manual.
- **`sqllogictest` is now the widest answer check on the `Engine` path.** It covers 12,878
  passing records out of 23,507 run. Its judge is DuckDB's expected text, though, and it gates
  per-directory counts, not records. Several of its checks pin DuckDB conventions the brief now
  lets Burrmill change:
  - value text for non-numeric types
  - row order in `nosort` answers, which carries DuckDB's default NULL placement
  - error-message substrings
  - "a statement DuckDB refuses succeeded"

  A deliberate convention change turns passes into wrong answers. The fix is
  `sqllogictest.sh --update`, which also accepts any real regression that lands with it.
- **The other DuckDB-free oracles are strong but narrow.**
  - The independent reference engines (`generated_folds.rs`, `slt_corpus.rs`) test the owned
    `Burrmill` fold engine, not `Engine`.
  - On `Engine` the oracles are per feature: `i256` for decimals, `fsum` for float sums, brute
    force, closed-form counts (`df_spilljoin.rs`), and rule-off comparisons (`df_fold.rs`,
    `df_narrow.rs`).
  - The bench's determinism run generates statements, but it compares Burrmill with itself and no
    workflow runs it.
- **More hand-written expectations are DuckDB's answers now.** Since `271a4c6`, four files were
  added that are explicitly "as DuckDB gives it": `df_duckaggregates`, `df_duckfunction`,
  `df_duckjoins` and `df_ducktypes`. With `df_engine`, `df_checked` and `df_lambda` they are
  Burrmill's contract by inheritance, byte-exact.
- **Nuthatch is the only place answers meet subgraphs.** It has three mechanisms:
  - Frozen Network Subgraph answers at pinned blocks, checked by `network_contract.rs` and
    `serve::tests::*network*`, nightly only and for one nest.
  - The daily Lodestar parity timer, whose nest stopped on 2026-10-13.
  - The release gate, which compares with the previous release only, byte-exact, and blocks
    nothing.
- **Nuthatch `origin/main` pins Burrmill at tag `v0.5.3` (`fb86975`), 7 commits behind
  `c445ea5`.** `embed/` now pins the same rev, so the node and the tab agree.
- **The gap:** a wrong answer that is stable across threads and layouts, comes from a rewrite or a
  spill, and appears in a nest's view shape that neither the hand tests nor DuckDB's suite has.
  `sqllogictest` narrows it for generic SQL. Nothing judges nest-shaped statements on a Burrmill
  PR.
- **The proposal** reuses what exists. Four parts:
  - **Judged nest slices.** Commit real-nest slices to burrmill with answers judged against a
    subgraph.
  - **A record-level `sqllogictest` baseline.** Convention-dependent records become their own
    class, and are compared by value.
  - **Nuthatch.** The release gate compares values and judges by frozen subgraph answers, and the
    network replays run on pin bumps.
  - **Nightly.** Determinism runs there with a rule-off oracle.

  Throughout, values are compared semantically, so conventions can change without rewriting the
  suite.

## 1. Burrmill

### What runs, and when

| When | Workflow | yatr tasks | What it proves about answers |
|---|---|---|---|
| Every PR and push to main | `ci.yml` `fmt` | `fmt-check`, `fuzz-lock`, `agents-check` (`ci.yml:21-47`) | nothing about answers |
| Every PR | `ci.yml` `burrmill` | `lint`, `test`, `cli` (`ci.yml:51-89`, `yatr.toml:28-52`) | the whole `crates/burrmill/tests` suite, default graph and `--features datafusion`; the CLI's tests |
| Every PR | `ci.yml` `bench` | `bench-lint` (`ci.yml:91-121`) | clippy only; "the bench has no tests" (`ci.yml:91`) |
| Every PR | `ci.yml` `sqllogictest` | `sqllogictest` (`ci.yml:123-155`, `yatr.toml:180-186`) | DuckDB's `test/sql` at `v2.0.1` against `Engine`, held to `docs/bench/sqllogictest-baseline.tsv`; see below |
| Every PR | `ci.yml` `ingest-wasm`, `tab-wasm` | `ingest`, `ingest-size`, `tab`, `tab-build`, `engine-size` | reader tests, one heap test in `burrmill-wasm/tests/result_rows.rs`, unit tests in `burrmill-wasm/src` |
| Every PR | `ci.yml` `cli-musl` | `cli-musl` (`yatr.toml:170-177`) | `musl-smoke.sh`: one strict deterministic receipt made and verified on `corpus/receipts` |
| Every PR (not in `yatr ci`) | `ci.yml` `demo` | `demo-test` (`yatr.toml:109-127`) | 16 Playwright scripts; only `demo/receipt.mjs` checks an answer, byte for byte against a native receipt |
| Tag `v*` | `release.yml` (new) | none | the same receipt smoke on five targets, before publishing |
| Nightly 03:23 | `fuzz.yml` | `fuzz` csv and sql, 600 s each (`fuzz.yml:22-67`) | crash-only: `fuzz/fuzz_targets/sql.rs` asserts no panic |
| Nightly 03:23 | `fuzz.yml` | `generated-folds` at 3,000 cases (`fuzz.yml:69-92`) | the BTreeMap oracle at 50x the PR default of 60 (`generated_folds.rs:265-270`) |
| Manual | none | `determinism` (`yatr.toml:141-145`) | generated SQL at 1-32 threads over three layouts, 10,000 cases; DuckDB-free but in the bench crate |
| Manual | none | `asof` (`yatr.toml:135-139`), `tpch`, and the bench's `*-parity`, `views`, `engine-views`, `serve-views`, `slt`, `fuzz` subcommands (`burrmill-bench/src/main.rs:144-250`) | DuckDB as the oracle; 14 bench files name `duckdb::`; `tpch` fails on any answer differing from DuckDB's (`tpch.rs:351`) |

`BURRMILL_NEST` in `seal_layout.rs:112-116` is the only hook that reads a real nest, and it checks
segment names, not answers. `df_topn.rs:105` and `sandbox_corpus.rs:318` are `#[ignore]`.

### The `sqllogictest` job

`docs/bench/sqllogictest.sh` clones DuckDB's `test/sql` sparsely at `TAG=v2.0.1` (`:15`, `:33-35`).
It builds the `sqllogictest` example (`crates/burrmill/examples/sqllogictest/`, about 4,100 lines),
runs every file in its own process on one thread under a 30 s deadline (`:51`), and checks the
per-directory counts against the baseline (`:53`). Nothing of DuckDB's is committed or linked, so
the job survives `duckdb` leaving `Cargo.lock`.

The run of 2026-12-02 (`docs/bench/sqllogictest.md`), over 5,241 files and 79,719 records:

| Class | Records |
|---|---:|
| pass | 12,878 |
| refused | 7,392 |
| wrong | 247 |
| error | 2,990 |
| skipped | 56,212 |

**What it proves.** On statements DuckDB's authors chose, `Engine` gives DuckDB's answer or
refuses by name. It does so across the DataFusion planner and Burrmill's rewrites, in areas the
hand tests never reach:

| Directory | Passing records |
|---|---:|
| `function` | 2,320 |
| `types` | 2,737 |
| `join` | 1,184 |
| `aggregate` | 882 |
| `optimizer` | 667 |
| `window` | 336 |

It is the first generated-breadth check on the `Engine` path in CI, and it partly closes gap 1
below.

**What it does not prove.**

- It runs one thread and no budget (`sqllogictest.md`, "Each file runs in its own process on one
  thread"). It never spills, never runs several partitions, and never runs a nest-shaped view.
  Settings such as `threads` and `memory_limit` are skipped as no-ops.
- **The ratchet is on counts per directory, not on records** (`main.rs:488-571`; baseline header
  lines 1-3). A change that turns one passing record wrong and one wrong record right in the same
  directory leaves both counts unchanged and passes. So does a pass that becomes a refusal while a
  refusal elsewhere starts passing. `records.tsv` holds the per-record classes, but it is uploaded
  only on failure (`ci.yml:146-153`) and not compared.
- Its judge is DuckDB's expected answer, recorded by DuckDB's authors. That is a third party,
  which beats Burrmill recording its own answers, but it is still DuckDB's convention wherever
  convention enters.

**Checks that pin conventions the brief now allows to change.** From `render.rs:1-7` and
`sqllogictest.md` ("How a record is judged"):

1. **Value text for non-numeric types.** Every value is compared as DuckDB's
   `CAST(v AS VARCHAR)`: dates (`0001-12-31 (BC)`, `render.rs:621`), intervals
   (`-1 day -00:00:01.5`, `render.rs:631`), timestamps, lists, structs, booleans as `1`/`0`, and
   the empty string as `(empty)`. Numbers are tolerant: integers and decimals are compared by value
   after a cast, and floats within 1% plus 1e-8 (`render.rs:482`). Any other type is compared as
   exact text.
2. **Row order of `nosort` answers.** This is stricter than DuckDB's runner. A `nosort` answer of
   several rows is wrong if Burrmill's plan leaves the order unfixed, or if a rerun reorders it
   (`run.rs:819`, `:1773`). Every `ORDER BY` with NULLs in the key carries DuckDB's default NULL
   placement into the expected rows. Files that `SET default_null_order` are skipped, 2,842
   records, but the default is pinned everywhere else. `df_duckjoins.rs` already pins "a NULL
   inside a struct or list orders after every value, as in DuckDB".
3. **Error text.** `statement error` passes only on an error containing DuckDB's message.
4. **DuckDB's strictness.** A statement DuckDB refuses that Burrmill answers counts as wrong
   (`sqllogictest.md`, "wrong"). Any loosening Burrmill chooses reads as a regression.
5. **Column names and binder behaviour**, where a file's expected output depends on them
   (`binder`, 19 wrong).

So a deliberate change to NULL placement, interval or date text, or an error message fails CI. The
only remedy is `--update`, which rewrites the counts wholesale and accepts any real regression in
the same directories along with the intended change.

### The tests, by kind

`crates/burrmill/tests` now holds 82 files and 21,406 lines. 74 are declared `[[test]]` with
`required-features = ["datafusion"]`, and `src` adds 134 unit tests. Each file below is filed under
its main kind, with a second kind in brackets where it matters.

**Independent reference oracle (DuckDB-free, survives the removal as is).**

- `generated_folds.rs` (13 tests): a 15-line BTreeMap reference, plus layout and thread
  invariance (`:10-23`). It exercises `Burrmill`, the owned engine, not `Engine`.
- `slt_corpus.rs` with `tests/slt/{fold,cast_and_overflow}.slt`: 79 lines of hand-computed answers
  at three layouts (`:13-19`). Also `Burrmill` (`:115`).
- `df_strict.rs`: strict decimals against an `i256` oracle over a generated corpus (`:1-3`, `:285`).
- `df_decimal76.rs`: 76-digit decimals against `i256`.
- `df_floatsum.rs`: DOUBLE SUM and AVG against `math.fsum`, at several layouts.
- `df_extreme.rs`, `df_rangejoin.rs`: brute force.
- `df_narrow.rs`: the unlimited ordered answer as the oracle (`:146`).
- `df_fold.rs`: the same statement with the rule kept from firing (`:3-4`). This rule-off pattern
  is the cheapest DuckDB-free oracle the repo has.
- `df_spilljoin.rs` (new): a join spilled under a budget against counts known in closed form from
  the fixture (`:122-140`). This is the first spilled-answer check, on counts.
- `df_grouptotal.rs`, `df_havinggroups.rs`, `df_transitivekeys.rs`, `df_literalkeys.rs`,
  `df_staticfilters.rs` (new): TPC-H shapes for each new rewrite, mostly checked against the
  statement written without the shape the rule matches.

**Property and invariance.**

- `df_deterministic.rs`: the same Arrow IPC bytes at 1, 2, 8 and 32 threads over three splits.
- `cor1_seam.rs`: a conserved quantity across the hot∪cold race.
- `df_store.rs`, `df_receipt.rs`, `df_viewbudget.rs` (`:148`): the same answer from another store,
  another engine, another string layout.
- `df_unionorder.rs` (new): reruns to show the order is fixed.

A spilled aggregate or sort is still never compared with the unspilled answer by value.
`df_spillrepartition.rs:82` checks a row count.

**Golden, recorded from the engine.**

- `receipt_corpus.rs`: 11 statements over 3 committed segments, byte for byte through receipts;
  `BURRMILL_REGENERATE=1` rewrites them all (`:1-4`). `corpus/receipts/receipts.jsonl` changed in
  22 lines since `271a4c6`, a regeneration of exactly this kind.
- `generated_planner.rs` checks generated code, not answers.
- `demo/receipt.mjs`.

**Hand-written expectations, many of them DuckDB's answers.**

- `df_engine` (`:768`, `:793`, `:834`, `:894`, `:914`: "DuckDB 1.5's answers"; `:871` pins
  `NULLS LAST`; `:307` the `from_1` name)
- `df_checked` (`:773`, "measured against DuckDB 1.5")
- `df_lambda`, and since `271a4c6`:
  - `df_duckaggregates` (10 tests)
  - `df_duckfunction` (5)
  - `df_duckjoins` (5)
  - `df_ducktypes` (16)

  Each of these is "as DuckDB gives it", lifted from records `sqllogictest` found wrong.
- `df_emptysets`, `df_decimal_scale`, `df_textfiles` (new)
- `df_host`, `df_functions`, `df_addresses`, `df_topn`, `df_sharing`, `df_having`, `df_latest`,
  `df_outerorder`, `df_subqueries`, `df_params` and the rest

They do not link DuckDB, so they keep running, but they stop being evidence of parity. They become
Burrmill's frozen convention, byte-exact. Document 01 sorts contract from mimicry, and these, with
the five `sqllogictest` checks above, are what that sorting edits.

**Refusal.**

- `admitted_subset.rs`
- `sandbox_corpus.rs` with `corpus/sandbox/` (three new `exhaust-*` cases)
- `df_valuebound.rs`
- `df_decimal_scale.rs`
- the refusal halves of `df_checked.rs` and `df_params.rs`
- `cancellation.rs`

**Resource, metering and plan shape (not answer correctness).**

- budget and heap: `df_scanpool`, `df_scansort`, `df_windowbudget`, `df_foldbudget`,
  `df_sharedpool`, `df_joinbuffers`, `df_windowslices`
- metering: `df_metersizes*`, `df_meterstamp`, `df_meterstats`, `df_metrics*`, `df_scancpu`
- caches: `df_footers`, `df_sharedfooters`, `df_filelists`
- pruning and planning: `df_topkfilter`, `df_rangebounds`, `df_joinfilters`, `df_lowercase`,
  `df_buildside`, `df_builder`

**Fuzz.** Two crash-only targets, nightly. No differential target.

### Fixtures under `corpus/`

| Path | Used by | Real or synthetic |
|---|---|---|
| `corpus/deep-views/network-capacity.jsonl` (72 KB) | `df_deepviews.rs`, planning time | real: what nuthatch registered for one network-contract statement |
| `corpus/receipts/` (3 segments, 11 statements) | `receipt_corpus.rs`, `musl-smoke.sh`, `release.yml`, `cli.rs` | synthetic |
| `corpus/sandbox/` (109 `.sql`) | `sandbox_corpus.rs` | refusal cases |
| `corpus/ingest/` | `burrmill-ingest`, csv fuzz seeds | CSV edge cases |

No corpus holds a real nest's segments. The only answers in burrmill that anything outside
Burrmill agreed with are the `sqllogictest` expected results, and those are DuckDB's.

## 2. Nuthatch

Nuthatch is Burrmill-only (`src/engine.rs:1`, `src/engine_burrmill.rs:1`). DuckDB survives in
`src` as comments and names only.

**The pins.** `origin/main` (`4fe15f14`, 2026-12-02) pins
`burrmill = { tag = "v0.5.3" }` (`Cargo.toml:146`), which is `fb86975`, 2026-12-01. That is 7
commits behind `c445ea5`. `embed/Cargo.toml:48` pins the same commit by rev, so the node and the tab
now run one Burrmill. My earlier figure of 9 commits behind came from the stale local nuthatch
checkout (`7846cd2c`, 271 commits behind its own origin), whose pins were `8963974` and `24cc93e`.
A Burrmill change still reaches nuthatch CI only at a bump.

**CI tiers on `origin/main`.** `test-default` and `test-features` run on every PR, in the fast
tier. The slow tier runs in the merge queue, on `main` and `release/**`, or with the `full-ci`
label (`ci.yml:68-74`). Neither tier runs the network replays: `test-features` excludes them at
`ci.yml:849`.

### What tests `/sql` and its answers

| Mechanism | Where | When | Compared with |
|---|---|---|---|
| `src/analytics.rs` (153 tests), `src/serve.rs` (216, `serve::tests`), `src/engine_burrmill.rs` (23), `src/graph_query.rs` (33) | lib tests and `it` | every PR | hand-written expectations |
| `tests/concurrent_sql_does_not_corrupt.rs`, `e2e_tab_parity.rs`, `engine_batch_boundary.rs`, `lodestar_panel.rs` | `it` binary (`tests/it.rs`, 119 modules) | every PR | no crash; `tests/fixtures/tab-parity/expected.json`, recorded from a run (`e2e_tab_parity.rs:1-4`); hand expectations |
| `tests/network_contract.rs` (22 tests) and `serve::tests::*network*` | `network_contract` binary, `graph` feature | **nightly only** (`network-contract.yml:4-77`) | see below |
| `tests/delegation_fold_corpus.rs:240`, `network_contract.rs:227-229` | same | `#[ignore]`: operator checks needing `NETWORK_COLD_REPLAY_DIR` | frozen subgraph answers over an Arbitrum corpus not in the repo |
| `scripts/lodestar-parity.sh` with `tools/lodestar-parity` | Helsinki, `deploy/parity/nuthatch-parity.{sh,service,timer}` | daily | the **live** Network Subgraph through the gateway (`lodestar-parity.sh:41-44`) |
| `scripts/release-gate.sh`, `scripts/release-gate-run.sh` | ThinkPad, systemd `--poll` | per release | the previous release's answers on frozen copies of six nests (`docs/release-gate.md:310-336`) |

**Frozen subgraph answers already exist, for one nest.** The files in
`tests/fixtures/network-nest/validation/` (`genesis-parity.json`,
`horizon-allocations-reference.json`, `legacy-allocations-reference.json` and others) each record
the `block`, the `referenceDeployment`, the GraphQL `query` and the subgraph's `response`. Beside
them, `tests/fixtures/network-clients/*-facts.json` hold the captured chain rows. Two tests read
them:

- `network_contract.rs:568-660` runs the views through `analytics::query_hot_cold_at` and asserts
  the rows equal the subgraph's JSON.
- `serve.rs:16049-16100` asks `/graphql` and asserts
  `response["data"] == reference["response"]["data"]`.

This is the owner's rule, already implemented, with three limits:

- It covers the network nest alone.
- It runs nightly, at about twenty runner minutes (`network-contract.yml:1-2`), so a bump PR
  merges before it runs.
- It compares serde `Value`s exactly, so a text-format change fails it as loudly as a wrong number.

**The live comparison has nothing to query.** `lodestar-parity.sh:41` defaults to the Helsinki
allocations nest, and `docs/release-gate.md:328-330` records that the Helsinki nests stopped on
2026-10-13. I could not check the box. `docs/release-gate.md:212-216` names that daily parity, and
the DuckDB stage removed on 2026-10-04 (#1796), as the only checks that catch a wrong answer two
releases share.

**The release gate is a regression test.** Three properties matter:

- Answers are canonical text ("values exact"), hashed (`release-gate.sh:39-42`,
  `scripts/gate/common.sh:129-139`).
- The baseline is the previous release (`release-gate-run.sh:15-18`).
- It "does not block the tag or the release" (`docs/release-gate.md:5-6`).

A convention change reads as "answer differs" on every affected statement, and the response is a
new baseline, which absorbs any wrong value that rode in with it.

## 3. The gap

These are user-visible regressions that would pass every PR check in both repos once DuckDB
parity is gone.

1. **A rewrite answers wrong on a nest's view shape.** The rewrites are NarrowJoins, ShareRepeats,
   top-n, DistinctSplit, the outer-order and union-order rules, and the new TPC-H rewrites. On
   generic SQL, `sqllogictest` now catches much of this on one thread: 667 `optimizer`, 1,184
   `join` and 336 `window` records pass. On nests' layered views, multi-partition plans and nested
   left joins, no PR check in either repo has an oracle. The release gate sees it only if the
   previous release was right on that statement.
2. **A spilled aggregate or sort loses or doubles rows.** `df_spilljoin.rs` now checks a spilled
   join's counts. Nothing compares a spilled aggregate, sort or window with the unspilled answer
   by value, and `sqllogictest` never spills.
3. **A deliberate NULL-ordering change for speed silently changes which row a view picks.** The
   pattern is "latest row" `ORDER BY ... LIMIT 1` or `ROW_NUMBER() = 1` over nullable keys. CI
   does go red, through `df_engine.rs:871`, `df_duckjoins.rs` and `sqllogictest`'s `nosort`
   records. The remedy is to edit those tests and `--update` the baseline, which re-pins whatever
   the new build answers. Nothing then checks the view still returns the subgraph's entity.
4. **A deliberate text-format change ships with a value bug.** The change could be decimal scale,
   interval or date text. The same remedy applies: `receipt_corpus` regenerated, the
   `sqllogictest` baseline updated, the gate rebaselined. A wrong value in the same directory or
   statement rides through. `sqllogictest`'s numeric tolerance keeps decimals and integers safe
   from this; dates, intervals, lists and structs are not.
5. **A swap inside one `sqllogictest` directory.** One record breaks while another is fixed, in
   the same PR. The counts are unchanged and the job passes (`main.rs:488-571`).
6. **The owned fold substituted into an `Engine` plan diverges.** The BTreeMap oracle runs on
   `Burrmill` alone. Inside `Engine`, `df_fold.rs`'s hand tests are the coverage.
7. **A Burrmill bump in nuthatch regresses a network view.** The bump PR passes both tiers. The
   nightly replay goes red afterwards and files a scheduled-failure issue
   (`network-contract.yml:80-91`).

Format-only changes are not gaps under the new brief. Each regression above matters because a
value is wrong. Tests that fail today for a format-only change are a cost, not coverage.

## 4. Proposal

Five parts. Each extends something that exists, and each compares values, not text.

### 4.1 Semantic answer comparison, written once

Write one comparison and use it in Burrmill's tests, the gate and the nuthatch replays.

- Numbers are parsed to exact decimals, and doubles compared as `df_floatsum` guarantees.
- Dates, times and intervals are parsed to instants and durations, so `(BC)` against a minus sign
  is the same value.
- Lists and structs are compared element by element.
- NULL is a value, not a string.
- Rows are a multiset unless the statement orders them. Then order is checked only by the ORDER BY
  keys, with ties as multisets and NULL placement ignored unless the statement names
  `NULLS FIRST|LAST`.

`render.rs` already does the numeric half for `sqllogictest`. `scripts/gate/common.sh:92-139`
already decides ordered versus sorted for the gate.

### 4.2 `sqllogictest`: from counts to records, convention apart

Keep the job. It is the best DuckDB-free use of DuckDB's work there is. Change what it holds to:

- **Commit a record-level baseline** next to the counts: file, line and class, the content of
  `records.tsv`. Fail on any record that leaves `pass`, not on a directory's net count. This closes
  gap 5. `--update` then shows in the diff exactly which records moved.
- **Classify the convention-dependent records**, and compare them by the value comparison in 4.1.
  These are the five checks in section 1: non-numeric text, `nosort` order with NULLs, error
  substrings, DuckDB-only refusals, names. Rendering differences then stop counting as wrong. A
  record whose expected answer depends on a convention Burrmill has deliberately left (NULL
  placement, say) moves to a `convention` class with the reason. It is listed, not ratcheted.
  `df_duck*.rs` gets the same treatment when document 01 sorts each item into contract or mimicry.
- **Keep the tag pinned** (`sqllogictest.sh:15`). Moving it is a deliberate change with its own
  record diff.

Cost: a baseline file of some tens of thousands of lines and one report change. The run itself is
unchanged at its 30-minute ceiling (`ci.yml:125`).

### 4.3 Judged nest slices in burrmill, on every PR

Add `corpus/nests/<name>/` beside `corpus/deep-views/`, one for each gate nest that has a subgraph:
allocations, GNS, data-services, staking-archive and DIPS. Each holds:

- A few sealed segments cut to one block range from the frozen copies taken on 2026-10-12, aiming
  for 1-5 MB per nest.
- The nest's views, or a `register.jsonl` as `deep-views` has.
- A few dozen statements from kittiwake's gate sets that read that range.
- `answers.jsonl`, each answer tagged `judged: <subgraph deployment>@<block>` or `recorded`.

An answer is `judged` when the subgraph's answer to a time-travel GraphQL query at the same block
has the same values under 4.1. `lodestar-parity.sh` already writes such queries for allocations,
disputes, epochs and escrow. Store the subgraph response in nuthatch's `validation/*-reference.json`
shape (`block`, `referenceDeployment`, `query`, `response`). `BURRMILL_REGENERATE` may rewrite only
`recorded` answers. A judged answer changes only with a new subgraph capture.

One test runs every statement and compares by 4.1 under each of these variations:

- threads 1 and 8
- three layouts
- unbudgeted, and spilling under a small budget
- deterministic mode on and off
- each of Burrmill's own rules off in turn, as `df_fold.rs` does for one

Every variant must equal the judged answer. The rule-off runs cover gap 1 on nest shapes, the
budgeted runs gap 2, and the judged answers gaps 3 and 4.

Cost: a few MB of Parquet, and on the order of a minute or two in `yatr test`. That is unmeasured:
statements times about 12 variants over small slices.

### 4.4 Nightly, generated, on the `Engine` path

- Move `determinism` out of `burrmill-bench` so it survives the bench losing DuckDB. Run it in
  `fuzz.yml` at 10,000 cases.
- Give its generator a rule-off oracle, so a stable wrong answer from a rewrite fails.
- Point the `generated_folds` grammar at `Engine` as well, so the BTreeMap reference judges the
  substituted fold (gap 6).
- For `tpch`, compare with the TPC-H specification's own SF1 answer set rather than with DuckDB
  (`tpch.rs:351` today). That is a judge from outside both engines, at no running cost.

### 4.5 Nuthatch: the replays on the bump, the gate judged

- **Run `network-contract.yml`'s replays on any PR that changes the Burrmill lines** of
  `Cargo.toml`, `embed/Cargo.toml` or `Cargo.lock`. That is a path condition in the `changes` job
  (`ci.yml:81`). About twenty runner minutes, on bump PRs only. Switch their `assert_eq!` on rows to
  4.1 (gap 7).
- **Capture subgraph responses for the gate's statements** at each frozen copy's `sealed_through`
  (its `PROVENANCE`). Judge those statements by the captures, not by the previous release; the
  rest stay regression-only, compared by 4.1. This restores what `docs/release-gate.md:214-216`
  says daily parity and the DuckDB stage provided, without a live nest.
- **Gate every Burrmill bump with one pass**, using `release-gate-run.sh --binary PATH --sha SHA`,
  and leave timing to the release runs.
- **Repoint the daily parity unit** at a frozen copy served by the candidate, with the subgraph
  asked at the copy's pin.

### What this does not cover

- **Nests with no subgraph**, which include QoS and most third-party nests. There, invariance is
  the only judge, and a wrong answer every plan agrees on passes.
- **Data after 2026-10-12.**
- **SQL outside both DuckDB's suite and the nests' views.** Burrmill's own extensions, such as
  `div(..., 'half_even')`, are judged only by their hand tests and `i256`.

## Files

- **Burrmill:**
  - CI and tasks: `yatr.toml`, `.github/workflows/{ci,fuzz,release}.yml`
  - `sqllogictest`: `docs/bench/sqllogictest.{sh,md}`, `docs/bench/sqllogictest-baseline.tsv`,
    `crates/burrmill/examples/sqllogictest/`
  - tests and fixtures: `crates/burrmill/tests/*.rs`, `crates/burrmill/tests/slt/`, `corpus/`,
    `fuzz/fuzz_targets/sql.rs`
  - CLI and tab: `crates/burrmill-cli/tests/cli.rs`, `crates/burrmill-cli/musl-smoke.sh`,
    `crates/burrmill-wasm/tests/result_rows.rs`, `demo/*.mjs`
  - bench: `crates/burrmill-bench/src/{main,fuzz,tpch}.rs`
- **Nuthatch:**
  - pins: `Cargo.toml`, `embed/Cargo.toml` (at `origin/main`)
  - CI: `.github/workflows/{ci,network-contract}.yml`
  - tests: `tests/{it,network_contract,delegation_fold_corpus,e2e_tab_parity}.rs`, `src/serve.rs`
  - fixtures: `tests/fixtures/network-nest/validation/`, `tests/fixtures/network-clients/`
  - parity and gate: `scripts/{lodestar-parity,release-gate,release-gate-run}.sh`,
    `scripts/gate/common.sh`, `deploy/parity/`, `docs/release-gate.md`
