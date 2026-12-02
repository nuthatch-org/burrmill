# Where matching DuckDB costs speed, and what dropping it would win (#496)

2026-12-02. Read and grep only: nothing was built or run for this note. File and line references
are to `c445ea5`. Figures are quoted from `docs/bench/`,
`docs/progress-log.md`, `docs/research/replacing-duckdb/` and the comments on #433, #472, #431 and
#384. Anything not measured there is marked **estimate**.

The brief, as amended by the owner: there are no external users, so DuckDB-compatible behaviour may
be broken where that buys speed. Only correctness binds: the right answer, or a refusal where the
answer would be wrong. So each item below is judged by what DataFusion's native behaviour, or the
fastest correct alternative, would win.

## Summary

**The premise does not hold up.** Matching DuckDB is not what keeps Burrmill slower than DuckDB.
The evidence:

- **Stock DataFusion is itself 2.28x DuckDB 2.0.1 on TPC-H SF10**, with none of Burrmill's parity
  code. In the 2026-11-25 table (`docs/bench/tpch.md`, SF10 section), datafusion-cli 55.2.0 takes
  14.6 s over the 22 queries against DuckDB's 6.4 s, at the same 8 threads in the same window. Per
  query it is 0.90x (Q13) to 4.46x (Q18).
- **Burrmill now runs at or under datafusion-cli on most queries.** Stitching the latest per-query
  A/Bs on #433 together (different days and loads, so this is an **estimate**), Burrmill takes
  about 10.6 s over the 21 it answers at SF10, against datafusion-cli's 12.6 s and DuckDB's 5.7 s
  for the same 21: about 1.9x DuckDB. The whole of that improvement since 2d44933 came from planning
  rules (build sides, where filters run, semi joins on kept keys), not from removing parity.
- **Switching the parity machinery off did not close the gap to stock DataFusion.** #384's matrix
  (`docs/bench/tpch-tax.md`) turned off checked arithmetic, exact sums, `DuckSemantics` and the
  2,048-row batch, alone and together. "All off" still trailed datafusion-cli on Q1, Q3-Q6 and
  Q10-Q12, and the duck-off and arith-off columns had as many queries slower as faster, which is
  noise. Exact sums off changed Q1 and Q12's answers.
- **What remains against DuckDB is named in the A/Bs, and none of it is parity**: Parquet decode
  (Q1's scan 2.37 s of CPU against DuckDB's 1.28 s), hash join probing (Q4's 38.46M probed rows,
  its `orders` scan 644 ms of CPU against 360), joins planned without statistics, dynamic filters
  evaluated as row filters (Q17's two `lineitem` scans), string data moved between operators
  (memcpy and allocation are 18-32% of self-time on the production views,
  `where-the-time-goes.md`), and a spilling join that scales badly (Q21 at SF100 23.21x, #435).

The one clear case where parity did block a DataFusion optimisation is historical: DataFusion's
`eliminate_group_by_constant` was switched off because a rewritten `TRY_CAST` key collided with its
own name, and the constant key it left made Q2 and Q17 quadratic (179 of Q17's 190 partial-aggregate
CPU seconds at SF10). `LiteralGroupKeys` fixed that in #399 (`session.rs:722`).

Ranked by expected payoff. "Parity" marks a cost that exists to match DuckDB; "elsewhere" marks a
lever that has nothing to do with DuckDB but is where the time is.

| # | Opportunity | Kind | Expected payoff | Evidence |
|---:|---|---|---|---|
| 1 | Join planning from real statistics (build side, collect or partition) instead of no statistics and heuristics | elsewhere | Tens of percent on join-heavy TPC-H queries; the #433 rules that stand in for it gave 1.3x to 2x each | measured per rule on #433 |
| 2 | Scan decode and dynamic-filter cost in the vendored Parquet source | elsewhere | Q1's scan is 1.85x DuckDB's CPU; Q17's residual is its two scans | measured |
| 3 | Grace hash join for spilling (#435) | elsewhere | Q21 SF100 from 23x toward the 5x target | measured gap |
| 4 | 8,192-row batches under a budget, with a byte guard for wide cells | elsewhere | **estimate** 5-25% on Q3, Q4, Q10, Q13, Q16-Q20; #384 saw this under load 9-38 | measured, noisy |
| 5 | Small statements: a planning path or plan cache that skips DataFusion's `SqlToRel` and naming | elsewhere | Reused plans are already 0.47x DuckDB's p50; fresh text is 1.45x-1.8x | measured |
| 6 | Exact aggregates at native width: `Decimal128` partial state, an i128 fast path for sums and averages, sums of integers kept as `BIGINT` | parity | **estimate** a few percent on aggregate-heavy queries; Q17's `checked_avg` was 423 ms of partial CPU against 96 (before #465); one fewer coercion pass in planning | partly measured |
| 7 | Drop the answer-order guarantees (`OutermostOrder`, `UnionOrder`) | parity | **estimate** one sort per view statement whose view ends in `ORDER BY`; zero on TPC-H | not measured |
| 8 | The DuckDB analyzer rules' planning time (`DuckSemantics`, `DuckComparisons`, `DuckDoubles`, the AST rewrites) | parity | **estimate** 4-8% of a fresh small statement; zero on TPC-H execution | partly measured |
| 9 | `DuckDoubles` as Arrow's cast, correctly rounded | parity | Negligible on speed; fixes a known misrounding | read from code |
| 10 | Result encoding, footer binding, NULL placement, column naming | parity | About zero | read from code |

Plainly: if every item marked "parity" were dropped tomorrow, TPC-H would move by a few percent at
most and small statements by perhaps a tenth. Items 1 to 5 are where Burrmill gets to DuckDB's
speed, and they need no change to any answer.

## How the costs were sorted

For each item: what it does, what it costs (measured or **estimate**), whether dropping it changes
answers or only DuckDB's shape of them, and what the native or fastest correct alternative wins.
"Correctness" below means the item stops a wrong answer, so it stays whatever DuckDB does.

### 1. Checked `+ - *` and negation (`CheckedArithmetic`, `df/rule.rs`; kernels in `df/checked.rs:673`)

- **What.** Every integer and decimal `+ - *` and unary `-` becomes `checked_add` and its kin, which
  refuse on overflow, where DataFusion's operators wrap. Decimal results are also checked against
  their declared precision.
- **Kind: correctness.** A wrapped sum is a wrong answer. DataFusion's native operator is therefore
  not an option.
- **Cost, measured.** Before #465, Q1 at SF10 spent 1.02 s of CPU in one checked projection and
  1.01 s evaluating the aggregate's checked arguments; Q1 was 1,065-1,165 ms. #465 runs a batch in
  plain i128 where its magnitudes show no row can overflow (`checked.rs:750`), one 64-bit multiply
  where both factors fit, and arrow's checked kernel only for the rest. After it, those two costs
  are 333 ms and 333 ms of CPU and Q1 is 629-677 ms (`tpch.md`, Q1 section). The batch check is
  now the fastest correct form; what remains is one magnitude scan per operand per batch.
- **What dropping it would win.** Nothing correct. The residual against wrapping arithmetic is
  **estimated** under 5% of Q1 and zero on queries without decimal arithmetic.
- **A side cost.** The checked functions are opaque UDFs: they declare no `evaluate_bounds`,
  `output_ordering` or `preserves_lex_ordering` (only `df/bound.rs:876-914` and
  `df/ordering.rs:93-147` do). So `ORDER BY a + 1` over input sorted on `a` sorts again, and interval
  reasoning over `a + 1 > 5` is lost. Declaring ordering and bounds on `checked_add`/`checked_sub`
  (monotone in each argument) is cheap and changes no answer. **Estimate**: no TPC-H query gains;
  some view statements may.

### 2. Exact `SUM` and `AVG` (`checked_sum`, `checked_avg`; `df/checked.rs:30-230`, rewrite in `df/rule.rs:422-508`)

- **What.** Sums and averages over integers and decimals accumulate in a `Wide<N>` of 2, 3 or 5
  64-bit limbs (`checked.rs:179`), so no partial sum can overflow and a refusal does not depend on
  row order. The partial state crosses repartitions as `FixedSizeBinary(16|24|40)` plus a `UInt64`
  count (`checked.rs:137-151`). Two shapes are DuckDB's: a sum of any integer is `DECIMAL(38,0)`,
  DuckDB's HUGEINT (`checked.rs:76-85`), and `avg` of an exact input is `DOUBLE`
  (`rule.rs:508`, progress log "avg is DOUBLE").
- **Kind: correctness for the refusal; DuckDB's shape for the types.** DataFusion's own sum wraps
  silently on i128 overflow, so it cannot stand in. #384 found that switching the exact sums off
  changed Q1 and Q12's answers (`tpch-tax.md`, "Answers and refusals"); which part of the difference
  was overflow and which was DataFusion's decimal `avg` type was not recorded.
- **Cost, measured.** On Q17 at SF10, `checked_avg`'s partial aggregate took 423 ms of CPU against
  datafusion-cli's plain `avg` at 96 ms (#431, `tpch.md` "Q17 at SF10 is within 1.5x"). That was
  measured before #465, which made both aggregates add from the value buffer with NULLs and the
  filter folded into one mask; the figure after #465 has not been taken. #384's "sums off" column
  was noise either way outside Q1 and Q12.
- **Fastest correct alternative.**
  - Accumulate in i128 and fall back to the wide accumulator only for a batch whose magnitudes
    could overflow, as #465 did for scalars. For `Decimal128` inputs with precision up to 28, 2^63
    rows cannot overflow 128 bits at all, so three limbs buy nothing there.
  - Carry the partial state as `Decimal128` (16 bytes) instead of `FixedSizeBinary(24)`, and do not
    carry a count for `sum` where a null mask will do. That is a third less data through every
    repartition of a grouped aggregate (**estimate**).
  - Sum integers to `BIGINT` with a refusal past it, not to `DECIMAL(38,0)`. Everything downstream
    of the sum then runs on i64 instead of checked decimal kernels. It also removes the reason for
    the second coercion pass, `coercion::Again` (`session.rs:673`), whose comment says it exists
    because checked sums change their output type. `type_coercion` costs 23 µs a statement on calls
    that change nothing (`where-small-statements-go.md`, per-rule table), so **estimate** 10-20 µs
    of a fresh statement's ~700 µs, 2-3%.
  - Share one sum and count between `sum(x)`, `avg(x)` and `count(x)` over the same argument. Not
    a parity item: DuckDB does this and Burrmill does not (`tpch.md`, end of the Q1 section). Q1 has
    seven sums and averages over four arguments; **estimate** 10-20% of its 1.49 s of aggregate CPU.
- **Expected win**: a few percent on aggregate-heavy statements (**estimate**). The answer changes:
  `sum` over integers prints as BIGINT and refuses past 2^63 instead of answering up to 10^38.

### 3. `DuckSemantics` (`df/dialect.rs:4007-4075`)

- **What.** One analyzer pass doing a dozen rewrites: `/` between numbers is `DOUBLE`
  (`divide_as_double`, `dialect.rs:4481`); `//` and `%` by zero left NULL where DuckDB would not have
  evaluated them (`guard_zero`, `dialect.rs:4392`) and `%` by zero beside a float made NULL
  (`modulo_by_zero`, `dialect.rs:4448`); `to_timestamp` and date arithmetic in microseconds and UTC;
  rounding before an integer cast; timestamp text in DuckDB's form; a `Nullable` wrapper on `CASE`
  where DataFusion's logical and physical nullability disagree (`dialect.rs:4196-4223`); `TRY`;
  INTERVAL, blob, temporal and nested comparisons in DuckDB's order; HUGEINT rounding.
- **Kind: mostly DuckDB's semantics.** `TRY`'s refusals, the `CASE` nullability repair (without it
  the physical planner refuses some plans) and the nested-NULL comparisons are needed for a correct
  answer or any answer. `/` as DOUBLE and the microsecond timestamps are DuckDB's choice.
- **Cost, measured.** #384's duck-off column: no consistent change (Q3, Q4, Q5, Q11, Q12 slower
  with it off; Q18-Q22 faster; loads 8.5-38). Planning: 10 µs a statement on calls that changed
  nothing, 1.4% of a fresh small statement's thread (`where-small-statements-go.md`).
- **Native alternative.** DataFusion's `/` on decimals divides in i128 at a widened scale, and on
  integers truncates. An i128 division is several times the latency of an f64 division, so the
  native decimal `/` is **likely slower**, not faster, per row (**estimate**). Integer `/` as native
  integer division is faster only marginally and changes `7/2` from 3.5 to 3. The other rewrites
  touch only statements that use those types or functions.
- **Expected win**: zero on TPC-H execution; 1-2% of a fresh small statement if the pass were
  removed (**estimate**, from its measured share).

### 4. `DuckComparisons` (`df/dialect.rs:4512-4530`)

- **What.** Ordering comparisons between text and numbers refused; text beside a boolean cast to
  BOOLEAN; `//` beside a DECIMAL in DOUBLE.
- **Kind.** The refusal is DuckDB's; DataFusion would compare by casting. Neither answer is wrong.
- **Cost, measured.** Planning only: 8 µs a statement unchanged, 1.9% of a fresh small statement;
  2.5% of planning on the network contract's deep statements (`where-planning-goes.md`). It still
  walks every node (`docs/progress-log.md`, 2026-11-22 entry: "`checked_arithmetic` and
  `duck_comparisons` still walk every node").
- **Expected win**: 1-2% of a fresh small statement if removed (**estimate**); the same is
  available without removing it, by the read-only early-out #371 gave `fast_text_casts`.

### 5. `DuckDoubles` (`df/doubles.rs`, registered at `session.rs:683`)

- **What.** Every cast from DECIMAL to DOUBLE becomes `burrmill_decimal_to_double`, which rounds as
  DuckDB does, "which is not always correctly" (`doubles.rs:1`): past 2^53 it adds the integer part
  and the fraction, rounding twice.
- **Kind: mimicry, and slightly wrong.** The progress log records DataFusion and DuckDB disagreeing
  on 24 of 3,011 sampled HUGEINTs before it.
- **Cost.** Per row it iterates `Option`s into a builder (`doubles.rs:94-98`) where Arrow's cast is
  a vectorised unary kernel: **estimate** two to four times the per-value cost of the cast, on an
  operation that is a small share of any plan. Because it is an opaque UDF, DataFusion's
  cast-aware rewrites (unwrapping a cast in a comparison, pruning through a cast) no longer see a
  cast. Planning: 7 µs a statement unchanged.
- **Fastest correct alternative.** `v as f64 / 10^s` where `|v| < 2^53` and `s <= 22` is correctly
  rounded (both operands exact, one rounding), which is the common case; a correctly rounded slow
  path for the rest. That is faster than today and more correct than both DuckDB and Arrow.
- **Expected win**: negligible speed; one less misrounding.

### 6. Answer order: `OutermostOrder` and `UnionOrder`

- **What.** `enable_subquery_sort_elimination` is off (`session.rs:403`), so a view's or derived
  table's `ORDER BY` survives, and `OutermostOrder` (`df/outerorder.rs`, first analyzer rule at
  `session.rs:637`) then drops the sorts that cannot reach the answer. `UnionOrder`
  (`df/unionorder.rs`, last physical rule at `session.rs:803`) makes a `UNION ALL` at the top of a
  plan answer its arms in written order through `OrderedUnionExec` (`unionorder.rs:41`), each arm
  still started at once but read one after the other.
- **Kind: DuckDB's practice, not a SQL guarantee.** No answer is wrong without them; rows come in
  another order. nuthatch's views relied on the view order (nuthatch#1984), so dropping it means
  writing `ORDER BY` where the order is wanted.
- **Cost.** Not measured. `OutermostOrder` costs one sort of the view's output wherever a statement
  selects from a view that ends in `ORDER BY` with nothing above that reorders. Sorting is 0.6-17.7%
  of self-time on the production views (`where-the-time-goes.md`), but that includes window sorts.
  `UnionOrder` costs head-of-line waiting: a later arm stops once it has run its allowance ahead,
  and the first row of an answer waits for the first arm.
- **Expected win**: **estimate** up to 5-10% on view statements over large sorted results; zero on
  TPC-H, whose queries carry their own `ORDER BY`. Worth one measurement over the production views
  with the rule off.

### 7. Parsing and naming in DuckDB's dialect

- **What.** Text passes before the parser (list comprehensions, digit separators, adjacent
  literals, `ASOF`; `dialect.rs:49-90`), sqlparser's DuckDB dialect, an AST rewrite
  (`dialect.rs:1269` onward: NULLS LAST, `arg_max` as `first_value`, function renames, `if`,
  `LIKE` escapes, tuple comparisons, correlated top-N), case-insensitive identifier resolution
  (`Known`, `dialect.rs:790-950`), repeated output names deduplicated and restored
  (`dialect.rs:1004-1265`), and DuckDB's names for derived-table columns (`df/subqueries.rs`).
- **Kind.** Most is the language the views are written in (`ASOF`, `//`, HUGEINT, list
  comprehensions); without it they do not parse. The naming rules decide which columns an answer
  has: `subqueries.rs` exists because DataFusion's unaliased subquery "lost half its columns
  without a word", so part of it is correctness.
- **Cost.** Not separated. A fresh small statement on the ThinkPad after #376 spends 10.9% in
  parsing, 15.7% in `SqlToRel` and 12.6% in "Burrmill's own glue" (`where-small-statements-go.md`).
  The DuckDB-specific parts are a fraction of the first and third. **Estimate** 3-6% of a fresh
  small statement.
- **Expected win**: small, and dropping the dialect means rewriting every nest's views.

### 8. NULLS LAST by default (`dialect.rs:1350`, applied at `dialect.rs:3260` and `3298`)

- A sort option. It costs nothing at run time and changes which rows `ORDER BY x DESC LIMIT n`
  returns, which a test or user may depend on. **No speed to win**; leave it, or change it only for
  a reason other than speed.

### 9. Result encoding (`df/encode.rs`)

- **What.** nuthatch's JSON, shaped as duckdb-rs's `ValueRef` would print it, cell by cell through a
  `match` on the Arrow type (`encode.rs:97`); scaled decimals as text.
- **Cost.** Linear in the answer, on the host's JSON path only; not in any TPC-H or
  `dialect-latency` timing. **Estimate** under 2% of a small statement. Arrow's columnar JSON
  writer would be faster on large answers but changes the wire format nuthatch reads.
- **Expected win**: about zero for the engine.

### 10. Footer binding (`df/host.rs:385-520`)

- **What.** Binding a table reads every segment's footer "as DuckDB's `read_parquet` binds them all"
  (`host.rs:508`), and integer columns of different widths across segments take DuckDB's
  `union_by_name` type (`host.rs:523`).
- **Kind.** The union of columns across segments needs every schema, so reading them is needed for
  a correct column set, not mimicry. Footers are cached process-wide (#127; ENS
  `information_schema.tables` 5.6-7.0 s to 1.32-1.42 s after the first).
- **Expected win**: only on the first statement after a start or a new segment; nuthatch could hand
  over the schema it sealed instead. Not a throughput lever.

### 11. Items that cost nothing by default

- **Strict decimals** (`df/strict.rs`) and **deterministic mode** (`df/deterministic.rs`) are off
  by default. The `strict::Written` and `StrictDecimals` passes walk the plan; their time is inside
  the analyzer's per-rule figures and was not among the six dearest.
- **`parse_float_as_decimal`** (`session.rs:394`): `0.2` is `DECIMAL(2,1)`, not a DOUBLE. This is
  exactness, not mimicry; keeping literals exact is the correct choice and its cost is the checked
  decimal path above.
- **`SingleRowSubqueries`** (`df/onerow.rs`), **`NonEquiCorrelation`** and the other decorrelations
  (`df/correlate.rs`): these let DataFusion plan statements it refuses, and `burrmill_single` is
  the refusal of a to-one lookup that found two rows. Correctness.
- **`TRY_CAST` taint** (`rule.rs:1-11`): an aggregate over a value a lossy cast dropped refuses
  (Chief, 2026-09-29). Correctness.
- **Exact DOUBLE sums** (`df/floatsum.rs`, nuthatch#1849) are not DuckDB's: DuckDB's own `sum` over
  DOUBLE is order-dependent. They exist for reproducible last digits. Not measured here; **estimate**
  a few times a plain f64 add per value, on DOUBLE aggregates only, none in TPC-H. Whether a last
  digit that varies by thread count is "wrong" is the owner's call; deterministic mode could keep it
  if the default dropped it.

### 12. Not parity, but labelled as if it were: the 2,048-row batch (`session.rs:419`)

The comment calls 2,048 "DuckDB's vector", but the reason is nuthatch#1650: a projection is not a
pool consumer, so a batch of wide cells exists whole before the byte cap sees it. #384's batch-off
column (8,192 rows) kept every answer and was faster on most starred queries (Q3 791 to 653 ms, Q10
1,146 to 857, Q17 2,221 to 1,551, Q19 916 to 562), but at loads of 9 to 38, where DuckDB's own times
moved by similar margins. A byte guard on the projection would let the default go back to 8,192.
**Estimate** 5-25% on several queries; it needs a quiet-box A/B before anyone counts it.

## Where the rest of the gap is

Not parity, and listed so that nobody looks for it in the DuckDB layer:

- **No statistics.** `with_collect_statistics(false)` (`session.rs:386`), and the scans set no
  per-file statistics (progress log, `smallinputs.rs` entry), so DataFusion partitions every join.
  `BuildOnSmaller`, `JoinedGroups`, `TransitiveKeys`, `HavingGroups` and `StaticRowFilters` are
  guesses that stand in for statistics, and each was worth 1.3x to 2x on the queries it touched
  (#433 comments). Statistics from the footers already cached would let one mechanism replace
  several guesses.
- **Scans.** Q1's scan is 2.37 s of CPU against DuckDB's 1.28 s; the four decimal columns alone
  1.41 s (`tpch.md`, Q1 section). `pushdown_filters` is on for every scan (`catalog.rs:989`) and is
  turned off case by case; Q6's row filter cost 3.27 s of scan CPU against 1.84 s without (#453).
- **Joins and aggregates.** Q4's remainder is the join probing 38.46M rows and its `orders` scan
  (644 ms against 360, #469). Q1's aggregate is 1.49 s of CPU including the two text keys' hash
  lookups.
- **Moving strings.** memcpy and allocation are 18-32% of self-time on the heavy production views;
  `CoalesceBatchesExec` copying string views and `take` re-materialising addresses lead
  (`where-the-time-goes.md`).
- **Spilling.** Q21 under 2 GiB is 2.51x DuckDB at SF10, 7.70x at SF30, 23.21x at SF100 (#435),
  and RSS outside the pool passes budget plus 1 GiB (#437).
- **Small statements.** DataFusion's planner: `SqlToRel` 15.7%, its optimizer 15.0%, parsing 10.9%,
  physical rules 9.8%; naming every expression again on every schema derivation was 5.3% of the
  thread before the vendored `datafusion-expr` change (`where-small-statements-go.md`). With plans
  reused, 279 of 321 statements are at or under DuckDB's p50. The gap is the fresh-text planner, and
  the DuckDB rules in it are each 7-10 µs of a ~700 µs statement.

## Measuring against DuckDB once it leaves the workspace

What the bench has today:

- `burrmill-bench tpch` already runs DuckDB as a **separate process** when `DUCKDB=<path to the
  CLI>` is set (`crates/burrmill-bench/src/duckcli.rs`): it reads the same Parquet through
  `read_parquet`, times each statement with the CLI's `.timer`, and returns answers through a
  Parquet file read with the workspace's Arrow. Every figure on #433 since PR #432 was taken this
  way against the 2.0.1 release. Only the default path uses the bundled crate
  (`crates/burrmill-bench/Cargo.toml:19`, `duckdb = "=1.10504.0"`, the 1.5 line).
- `datafusion-cli` (`DFCLI=`) is the stock-DataFusion control, and it is the instrument that
  answers this note's question: Burrmill over datafusion-cli is Burrmill's own cost, datafusion-cli
  over DuckDB is DataFusion's.
- `dialect-latency` (#348's p50 bar) runs the **bundled** DuckDB in-process
  (`dialect_parity.rs:673`), because statements take hundreds of microseconds and the CLI's
  `.timer` reports to the millisecond.

What to do when the crate goes:

1. **TPC-H and ingest: keep the CLI path, make it the only path.** Delete the bundled default, keep
   `DUCKDB=` mandatory for any run that prints a DuckDB column, and record `duckdb --version` in the
   output as it does now. Answers: freeze DuckDB 2.0.1's answers for SF1 and SF10 as golden Parquet
   files (the #496 freeze task), so a run without the CLI still checks every Burrmill answer, and a
   run with it compares against both.
2. **Small statements: an out-of-tree harness.** A separate Cargo workspace (its own `Cargo.lock`,
   as `fuzz/` has, with a `fuzz-lock`-style check that it resolves), or a separate repository,
   linking the current duckdb-rs at the 2.0 line. It replays the dialect corpus's 321 statements
   over the same fixture, times each in-process with the same warm-up and repetition as
   `dialect-latency`, and writes per-statement p50s as JSON. `burrmill-bench dialect-latency` reads
   that file instead of opening a connection. The root `Cargo.lock` then holds no `duckdb`, which is
   #496's "done when". An alternative without Rust: the CLI with `PRAGMA enable_profiling = 'json'`
   reports each statement's latency in seconds at finer than millisecond resolution; this note has
   not checked that its figure covers the same span as `dialect-latency`'s.
3. **Published DuckDB figures** are a sanity check, not a ratio: they come from other hardware,
   other thread counts and other builds. The one place they are directly comparable is ClickBench
   (#385), whose published DuckDB results are on fixed cloud instances; Burrmill run on the same
   instance class would sit in the same table.
4. **The machine is the ThinkPad** (`ssh thinkpad`; i9-13980HX, 32 threads, 62 GiB, Linux 6.12),
   as every figure above. The method that has held up on it: 8 threads per engine, pinned
   (`taskset -c 16-23` in the small-statement runs); all engines in the same window, alternating
   rounds rather than one engine after another; best of 5 per round, three rounds; the 1-minute load
   recorded at the start and end of every round, and a round started only once it is under 4 (the
   2026-11-21 note found a busy box flatters Burrmill, because contention slows DuckDB's eight
   threads more). The box is shared with other builds and agents, so a run without its load figures
   should not be quoted. Answers compared before times are printed, as `burrmill-bench tpch` does.
