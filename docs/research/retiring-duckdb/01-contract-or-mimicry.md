# 01 · Correctness, convention or mimicry

Research for #496, 2026-12-02, read-only against `main` at `c445ea5`. Every DuckDB-shaped behaviour
in `crates/burrmill/src` is sorted into one of three classes. The owner ruled the same day that there
are no external users, so a breaking change is fine wherever it buys speed:

- **CORRECTNESS**: kept because without it the answer would be wrong or unsafe. Keep, and test
  against an exact oracle or a fixture, not against DuckDB.
- **CONVENTION**: an arbitrary choice copied from DuckDB. Free to change; each entry says what the
  fastest or simplest choice would be and what removing the rewrite saves.
- **MIMICRY**: imitation that is wrong or pure overhead. Drop.

Nothing was built or run. Costs come from code read here and from measurements already in the repo:
`docs/research/replacing-duckdb/where-small-statements-go.md` (per-rule analyzer times over 3,561
fresh statements, #348, taken at `8963974`, before the #419-#430 work below added steps to
`DuckSemantics`), `where-planning-goes.md` (deep view stacks, #347), `docs/bench/tpch-tax.md` (#384),
the 2026-11-11 scan-side pass (#267-#270) and nuthatch's RFC-0079 §S0 (JSON against IPC).

A first version of this note was written against `271a4c6`. In the 75 commits since, the
sqllogictest work (#386, #419-#430) added about 3,900 lines of DuckDB conformance in 15 new files and
176 mentions; those are folded in below and line numbers are `c445ea5`'s.

## Summary

`grep -ri duckdb crates/burrmill/src` finds 506 lines in 63 files. They fall into 81 behaviours:

| class | behaviours |
|---|---:|
| CORRECTNESS | 22 |
| CONVENTION | 49 |
| MIMICRY | 10 |
| neutral (DuckDB named as a benchmark yardstick or precedent, no behaviour) | about 45 lines, plus about 40 test names and "as DuckDB printed it" comments |

**Where the payoff is.** `04-where-parity-costs-speed.md` finds that switching the parity machinery
off does not close the TPC-H gap (#384: checked arithmetic, `DuckSemantics` and the 2,048-row batch
off changed nothing beyond load noise; exact sums off changed Q1 and Q12's answers). So the payoff
below is in three places, not in TPC-H execution: nuthatch's own workload (footers, result
encoding), planning time on small statements (#348: the DuckDB rules are about 25 µs of a fresh
statement's 703 µs), and code: the files that exist only for DuckDB conformance come to about 8,500 lines, before the rules inside `dialect.rs`.

**Top five by likely payoff, speed first, then code removed:**

1. **Binding every Parquet footer when a table is defined** (`df/host.rs:508`, MIMICRY). DuckDB's
   `read_parquet` does it; Burrmill copied it so a bad file refuses at definition. The 2026-11-11
   pass measured a new engine's first pass over every footer at 1,174 ms on 6,753 segments, and QoS's
   14,913 footers at 341 MB. That cache thrashes at both 704 MB and 2 GB: a count of the nest takes
   1.05 s warm and 4.2 s cold. Nuthatch's declared columns are already in hand (`df/host.rs:150`), so
   footers can be read as each file is opened.
2. **`/` as DOUBLE, and the DuckDB typing that rides on it** (`df/dialect.rs:4004`, `:4481`,
   `:3574-3860`, `:4387-4480`, `:5589-5680`, CONVENTION and MIMICRY). `DuckSemantics` (10 µs a
   statement unchanged when measured, and since given interval, BLOB, temporal and nested-order
   steps) and `DuckComparisons` (8 µs) exist mostly to retype arithmetic as DuckDB does. `//` beside a
   DECIMAL is float division, and whether a zero divisor raises depends on whether a scale-0 DECIMAL
   "was" a HUGEINT, which `duck_decimal` traces through the plan. One division rule removes most of
   both rules.
3. **DuckDB's text grammars and formats for non-numeric types** (`df/temporal.rs`,
   `df/intervals.rs`, `df/blobs.rs`, `df/doubletext.rs`, `df/textlist.rs`, CONVENTION). These are
   new since `271a4c6`: 2,333 lines of row-at-a-time parsers and printers that replace Arrow's
   vectorised casts so that DuckDB's sqllogictest text matches, plus a plan rewrite of interval sort
   keys. The nests store dates as `block_timestamp` UInt64 and values as text, so this is code
   removed rather than time saved on nuthatch.
4. **DECIMAL to DOUBLE through `DuckDoubles`** (`df/doubles.rs`, `df/checked.rs:487`,
   `df/printf.rs:146`, MIMICRY). DuckDB 2.0 fixed the double rounding of HUGEINT, and the code now
   follows it (`v as f64`). What is left is an analyzer pass over every plan (7 µs unchanged) and a
   scalar per-row loop with an i128 division and remainder for scaled values past 2^53, in place of
   Arrow's cast. The file's first line still says "not always correctly".
5. **Result encoding as duckdb-rs's `Debug` text** (`df/encode.rs:120-169`, MIMICRY for the text,
   CONVENTION for row JSON). Timestamps arrive as `"Timestamp(Microsecond, 1700000000000000)"`,
   blobs as `"Blob([..])"`. RFC-0079 measured a 100,000-row export at 41.8 ms to encode as JSON and
   8.0 ms as IPC, and 36.8 ms against 2.3 ms to decode.

Next by code removed: DuckDB's column names (C7-C9, about 2,100 lines and three AST walks a
statement), the error rephrasing (C10, 483 lines) and the binder-error reproduction (C32).

**Decisions the owner must make:**

1. **What `/` means.** DOUBLE (DuckDB, today), DataFusion's native (integer division for integers,
   DECIMAL for DECIMAL), or exact DECIMAL by default (strict decimals, `div()`). Item C2.
2. **Whether strict decimals becomes the default.** `docs/sql.md` says DECIMAL "follows DuckDB"
   unless `set_strict_decimals(true)`. With DuckDB gone the non-strict mode is a convention with no
   owner. Item C5.
3. **Where a corrupt segment is noticed.** Eager footer binding is also nuthatch's corruption probe:
   a file that is not Parquet refuses the definition and the host defines the table from what remains.
   Lazy footers move that to the first scan of the file. Item M1.
4. **The `/sql` result encoding.** Keep JSON rows but write timestamps, dates, blobs and intervals as
   ISO and hex text, or make IPC the default. Scale-0 DECIMALs stay digit strings either way (C14).
5. **Identifier case.** Keep case-insensitive resolution (cheap since #371) or take DataFusion's
   (unquoted lowercased, quoted exact), which breaks every unquoted camelCase column in the nests.
6. **Result column names and error text.** nuthatch keys on both. `count_star` appears in
   `entities.rs:653`, though it comes from nuthatch's own parse, not from result names. Hints match
   on `Catalog Error: Table with name` and `Binder Error: Referenced column` in nuthatch
   `src/main.rs:1531`, `src/mcp.rs:2291-2306`, `src/analytics.rs:7161-7314` and `src/serve.rs:7567`.
   Changing either is a coordinated change in both repos.
7. **The dialect's vocabulary.** Decide which DuckDB syntax and functions stay as Burrmill's own
   dialect (`GROUP BY ALL`, `QUALIFY`, `ASOF`, list comprehensions, `printf`, JSON functions,
   `EXPORT_STATE`, ...). The nest views use some of them (01-duckdb-surface.md §2), so dropping one
   means rewriting views. None costs speed.
8. **What the `sqllogictest` CI gate is for.** As built, it ratchets conventions as hard as
   correctness: dropping any item below can lower a directory's passes and fail CI. See the last
   section.

## What was promised

`docs/sql.md` promises that "a nuthatch view written for DuckDB answers unchanged", and that the
admitted spellings answer "as DuckDB does", checked by `dialect-parity` byte for byte. Under the new
ruling that promise becomes Burrmill's own table of admitted syntax: each row restated without "as
DuckDB" and held by a fixture. `01-duckdb-surface.md` §5 lists what nuthatch clients depended on:
scale-0 DECIMALs as digit strings, `COUNT(*)` as a number, timestamps as `Debug` text, and error
phrases matched word for word. Only the first is a correctness matter (C14).

## CORRECTNESS

Keep each, and test it without DuckDB.

| # | where | behaviour | cost and evidence |
|---|---|---|---|
| R1 | `exec/checked.rs:18`, `error.rs:11`, `df/checked.rs:76` | Integer and HUGEINT arithmetic and SUM checked, refused on overflow; integer sums widen to DECIMAL(38,0). Burrmill is stricter than DuckDB here (01-duckdb-surface.md §2: DuckDB's `SUM(HUGEINT)` wrapped). | `checked_arithmetic` 9 µs a statement unchanged; exact sums off changed TPC-H Q1 and Q12 (#384) |
| R2 | `df/checked.rs:994` | `MIN % -1` and `MIN // -1` refused, where Arrow wraps to 0 | none |
| R3 | `df/dialect.rs:5001` | `avg` of integers summed exactly as DECIMAL(38,0), not in floats, which are inexact past 2^53 | checked aggregate |
| R4 | `df/lists.rs:317` | `list_sum` exact for integers and decimals | none |
| R5 | `df/dialect.rs:4672-4700` | `EXCEPT ALL` and `INTERSECT ALL` as bag operations, keeping `m - n` and `min(m, n)` copies; DataFusion removed every matching row | a row number on each side; the bug is DataFusion's |
| R6 | `df/onerow.rs:3` | A correlated scalar subquery finding two rows fails the statement, as the standard says; DataFusion 55 refuses to plan it | `count` plus `first_value` over every inner key (`:5-7`) |
| R7 | `df/subqueries.rs:3-7` (part) | An unaliased derived table with two columns of one name lost one of them without a word. The fix is correct; the `a_1` naming that carries it is C9 | see C9 |
| R8 | `df/emptysets.rs` (381 lines, #422) | A correlated subquery grouped by an empty grouping set (`ROLLUP`, `CUBE`, `GROUPING SETS ((), ...)`) answers a row for every outer row; DataFusion's decorrelation dropped the outer rows with no match | a numbered outer side and a LEFT JOIN, only for that shape |
| R9 | `df/rowcounts.rs` (326 lines, #421) | `COUNT(t.*)` does not count rows an outer join NULL-extended; DataFusion read it as `COUNT(*)`. The default name `count(t.*)` (`:242`) is convention | a statement rewrite |
| R10 | `df/usingjoins.rs` (555 lines) | `SELECT *` over `l LEFT JOIN r USING (k)` takes the kept side's `k`; DataFusion took the right side's, NULL where the left had a value. A `NATURAL JOIN` sharing no column is refused rather than planned as a cross join. The column order of `*` is convention | a statement rewrite |
| R11 | `df/dialect.rs:4387-4447`, `:3574-3620` | A `//` or `%` by zero under `CASE`, `AND`, `OR`, `COALESCE`, `TRY` or a window's arguments is NULL, since DataFusion evaluates eagerly what the guard was meant to skip (`CASE WHEN b <> 0 THEN a // b END` must not fail). The mechanism, NULL wherever it might be guarded, is a heuristic | a flag on `IntDiv`; a walk in `DuckSemantics` |
| R12 | `df/dialect.rs:2787` | `DISTINCT ON (k) ... ORDER BY o` keeps the first row by `o` for each `k`, which is what the construct means | a window |
| R13 | `df/doubletext.rs:5-6` | A DOUBLE cast to FLOAT refuses a finite value past FLOAT's range, where Arrow answers infinity | one check per value |
| R14 | `df/host.rs:157` | Segments merged by column name, so a column the ABI gained is read, not NULL | schema merge per table |
| R15 | `df/host.rs:248` | A row with no block number refused under a historical window, not dropped | one `CASE` per row on bounded reads |
| R16 | `df/host.rs:360` | A missing block number is NULL, not zero | none |
| R17 | `inspect.rs:1-14`, `:252`, `:336` | The `/sql` reachability rules: table functions limited to `generate_series`, `range`, `unnest`; base tables `[A-Za-z0-9_]+`, so a quoted path cannot read a file. A security boundary, already stricter than nuthatch's DuckDB walk (an unparseable statement is an error). Only the lowercasing and CTE inclusion of the returned list come from DuckDB | one parse, shared with the engine since #371 |
| R18 | `df/dialect.rs:4515` | Ordering text against a number (`'10' > 9`) refused rather than compared lexically or numerically by accident | part of `DuckComparisons` |
| R19 | `df/dialect.rs:4820` | An integer literal in an ordering comparison with a DATE or TIMESTAMP refused | as R18 |
| R20 | `df/dialect.rs:1356-1380` | `ORDER BY 'x'` or `ORDER BY 1.5` refused: it orders nothing | none |
| R21 | `df/tojson.rs:4`, `df/encode.rs:9-10`, the refusals in `docs/sql.md` "Refused by name" | Types and functions with no defined answer refused rather than guessed (`CAST(struct AS VARCHAR)`, `UHUGEINT`, `SELECT DISTINCT a ORDER BY b`, a literal over 64 bits) | none; the messages that say "as DuckDB" should be restated |
| R22 | `df/dialect.rs:3103`, `:3476` | `BIGNUM`/`VARINT` mapped to DECIMAL(38,0) and refused past 38 digits, not approximated (memory: network-nest-bignum-sentinels) | none |

C14, scale-0 DECIMALs encoded as JSON strings, is listed as a convention but is close to this
class: as JSON numbers they lose digits past 2^53 in every JavaScript client.

## CONVENTION

Ranked by likely payoff. "Native" means DataFusion's behaviour with the rewrite removed.

| # | where | behaviour | fastest or simplest choice | what removing saves |
|---|---|---|---|---|
| C1 | `df/encode.rs:22-43` | One `serde_json::Map` per row, keys in column order | IPC (`format=arrow`, which RFC-0079 S1 already serves) as the default for large answers | 41.8 to 8.0 ms encode, 36.8 to 2.3 ms decode on 100,000 rows (RFC-0079 §S0) |
| C2 | `df/dialect.rs:4004-4005`, `:4481-4510`, `:9-10` | `/` between numbers is DOUBLE | Decision 1. Native is integer division for integers, which silently truncates `a / b`; exact DECIMAL through strict mode is the safe choice; DOUBLE is the fast one and needs no rewrite if native is not chosen | part of `DuckSemantics`'s 10 µs; with M2 gone, a plain vectorised cast |
| C3 | `df/dialect.rs:4594` `union_floats`, `:4647` `duck_union`, `:4678` `set_op_types`, `:4846-4900`, `:5093`, `:5218`, `df/host.rs:523` | DuckDB's type where numbers meet in a UNION, CASE, comparison or schema merge: a float wins as DOUBLE; mixed-sign integers widen to a signed type twice the width (HUGEINT past 64 bits) | Native types, except where native refuses or loses digits | `DuckComparisons` 8 µs a statement unchanged, 1.9% of small-statement time, 2.5% of deep-view planning; about 300 lines |
| C4 | `df/dialect.rs:3574-3770` `IntDiv` | `//` exact and truncating, unsigned kept unsigned, typed as DuckDB types it | Keep `//` as exact truncating integer division (the nest views use it 24 times); drop the DuckDB typing table | about 150 lines |
| C5 | `df/strict.rs:4`, `:44`, `df/mod.rs:669`, `docs/sql.md` "Strict decimals" | DECIMAL follows DuckDB unless strict mode is on: lossy casts round, and `/` and `AVG` go to DOUBLE | Decision 2. Strict by default removes the non-strict casts and the first `StrictDecimals` pass | one analyzer pass; the DOUBLE paths of C2 and M2 |
| C6 | `df/temporal.rs` (749 lines), `df/duckfns.rs:231` | Text to DATE, TIME and TIMESTAMP by DuckDB's grammars (`/`, `\` or space between date parts, `11:` as 11:00, `24:00:00`, BC years, DuckDB's ranges), `infinity` refused, and DATE and TIME written as DuckDB writes them (`1994-08-14 (BC)`) | Arrow's casts, ISO 8601 only | about 750 lines; a per-row parser in place of Arrow's kernel on every such cast |
| C7 | `df/intervals.rs` (721 lines), `df/dialect.rs:2431`, `:4026`, `df/rule.rs:76-78` | INTERVAL text read and written as DuckDB does (`'1.5 WEEK'`, `2Y 1M 3S`, `2 years` not `24 mons`); comparisons and sort keys normalise 30 days to a month; `TIMESTAMP - TIMESTAMP` as days plus time | Arrow's interval casts and its field-wise ordering, or refuse ordering intervals | about 720 lines; a sort-key rewrite of the plan |
| C8 | `df/names.rs` (362 lines), `df/generated/duckdb_keywords.rs` (494), `df/mod.rs:1364-1382` | DuckDB's default names for unaliased columns (`count_star()`, `(a + b)`, `~~` for LIKE, `CAST('t' AS BOOLEAN)` for `true`); struct fields named `a`, not `s[a]` | Native names | about 900 lines and a printer pass a statement |
| C9 | `df/subqueries.rs` (1,016 lines) | Derived tables and CTEs renamed as DuckDB names them (`a, a` to `a, a_1`, without regard to case) | Refuse a repeated name in a derived table, which keeps R7 | about 1,000 lines and a bottom-up walk a statement |
| C10 | `df/dialect.rs:1004-1268`, `df/mod.rs:1124`, `df/tables.rs:30` | Two result columns of one name allowed (`SELECT *, a`), carried by a private suffix stripped from every batch | Refuse a repeated output name, as native does | about 260 lines; a schema rewrite a batch |
| C11 | `df/dialect.rs:790-1003`, `df/session.rs:1116` | Identifiers resolve without regard to case, quoted or not | Decision 5. Native normalisation needs no walk but breaks unquoted camelCase columns | two AST walks a statement (`Aliases`, `CaseFix`); 0.5 ms a query before the shared `Known` |
| C12 | `df/errors.rs` (483 lines), `df/mod.rs:803`, `df/dialect.rs:1306`, `:3612` | DataFusion's errors restated in DuckDB's first line (`Catalog Error:`, `Binder Error:`, `Division by zero`, `Out of Memory Error:`) so that nuthatch's hints match | Decision 6. Burrmill's own phrases, with nuthatch's matchers re-keyed | 483 lines; nothing at run time |
| C13 | `df/dialect.rs:174-260`, `:528`, `:620-660`, `:1458`, `:2224`, `:2494-2600`, `:2930-3000` | DuckDB's binder refusals reproduced, in DuckDB's words (#419-#421): `POSITIONAL JOIN`, MARK joins, words not taken as a bare alias, `UNNEST(UNNEST(x))`, a struct naming a key twice, `count` of two arguments, `COUNT(DISTINCT *)`, FLOAT bits outside 1-53, a DECIMAL of no digits, `INTEGER(n)`, UNNEST or a window under `GROUP BY ALL`, `NATURAL JOIN` on names differing in case. Some refuse what DataFusion would answer by a definition of its own (`count(a, b)` counts rows with both set) | Keep the refusals that stop an ambiguous query; let the rest take native behaviour and native wording | several hundred lines in `dialect.rs` |
| C14 | `df/encode.rs:113-120` | Every DECIMAL as a JSON string; scale-0 as digits | Keep (see the note under CORRECTNESS) | none |
| C15 | `df/doubletext.rs` (195 lines), `df/fastcast.rs:153-160` | `CAST(double AS VARCHAR)` as DuckDB writes it (`1e+100`, `1000000000000000.0`) | Arrow's text | about 150 lines and a UDF on every such cast |
| C16 | `df/textlist.rs` (432 lines), `df/fastcast.rs:86-100` | `CAST(text AS VARCHAR[])` split by DuckDB's state machine, quotes and escapes | Refuse the cast, or read JSON arrays | about 430 lines |
| C17 | `df/blobs.rs` (236 lines) | Text to BLOB reading `\xAA` escapes, BLOB to text as DuckDB writes it; a number's cast to BLOB refused | Arrow's casts (UTF-8 bytes), keep the refusal | about 200 lines |
| C18 | `df/unionorder.rs` (238 lines, #430) | `UNION ALL` answers its arms in written order (`OrderedUnionExec`): every arm starts at once, the answer reads the first to its end, then the next | Native interleaving; SQL defines no order without `ORDER BY` | later arms' batches wait behind the first; the first row of a later arm cannot lead. Not measured |
| C19 | `df/dialect.rs:1348-1355` | NULLs last in both directions | `default_null_ordering = "nulls_last"` in the session config (DataFusion 55.2 has it, `datafusion-common` `config.rs:314`), or native `nulls_max` | an AST rewrite; no difference at run time |
| C20 | `df/nestedorder.rs` (149 lines), `df/dialect.rs:4059` | A NULL inside a struct or list sorts after every value in `<`, `>`, `BETWEEN` | Native (Arrow's default, NULL first), or refuse ordering nested values | about 150 lines |
| C21 | `df/outerorder.rs:1-6`, `df/session.rs:399-403` | A view's `ORDER BY` orders `SELECT * FROM v` (nuthatch#1984); subquery sort elimination switched off | Native elimination, with ordered output asked for at the top | sorts inside views the answer does not need; not measured |
| C22 | `df/corr.rs` (213 lines), `df/regr.rs` (149), `df/session.rs:552-553` | `corr`, `regr_slope` and `regr_r2` answer NaN where there is no spread, DuckDB's choice; DataFusion answers NULL, as PostgreSQL does | Native | about 360 lines; a wrapping accumulator |
| C23 | `df/dialect.rs:2029`, `:2339-2430`, `:5425`, `df/lists.rs:407-414`, `df/duckfns.rs:752`, `:1589`, `df/dialect.rs:2663` | DuckDB's NULL rules for list functions, `x op ANY(list)`, `list_contains`, `list || list`, `list_distinct`, `array_to_string(l, NULL)`, `cardinality`, `concat_ws`, `string_agg(x, NULL)` | Native, function by function | a few hundred lines |
| C24 | `df/session.rs:393`, `df/dialect.rs:3340` | `1.5` typed DECIMAL(2,1) (`parse_float_as_decimal`), digits as written | Keep: an exact literal is the standard and the safer choice. Native is DOUBLE | nothing worth having |
| C25 | `df/dialect.rs:1458` | An integer literal typed by its size (`-128` is INTEGER) | Native BIGINT for every integer literal | a rewrite; changes `typeof` only, and widths that C3 then fits |
| C26 | `df/dialect.rs:3074` | A bare `DECIMAL` is DECIMAL(18,3) | Native DECIMAL(38,10), or refuse a bare DECIMAL | one line |
| C27 | `df/checked.rs:923-933` | A DECIMAL product's width is the operands' widths added, and past it is overflow | Native width | a branch |
| C28 | `df/dialect.rs:3090`, `:4363`, `df/duckfns.rs:887`, `df/session.rs:395` | TIMESTAMP in microseconds; `to_timestamp` TIMESTAMPTZ, UTC, across DuckDB's range | Keep microseconds: native nanoseconds overflow past 2262 | none |
| C29 | `df/dialect.rs:4120-4330` `dates_as_duckdb` | `date_trunc(DATE)` and `DATE ± INTERVAL` are TIMESTAMP | Native (DATE stays DATE) | part of `DuckSemantics` |
| C30 | `df/dialect.rs:4338`, `df/duckfns.rs:228` | `CAST(timestamp AS VARCHAR)` as `2024-01-01 00:00:00+00` | Native ISO text | one rewrite |
| C31 | `df/dialect.rs:4445-4480`, `:3612` | `x % 0` beside a float is NULL; between exact types it raises, as `//` does | Raise everywhere outside R11's guarded places | one `nullif` a row over floats |
| C32 | `df/dialect.rs:5467-5590` `RoundInt` | A cast from a float or scaled DECIMAL to an integer rounds half away from zero first | Keep rounding or take native truncation; either is one rule | a UDF call a row |
| C33 | `df/constants.rs` (280 lines) | `MoveConstants`: `x - 95 > 0` becomes `x > 95` before evaluation | Keep: it avoids a spurious underflow refusal and leaves a bare column bound the scan can prune on. Drop the DuckDB case table where it decides `=` outright | 2.2% of deep-view planning; already read-only when idle (#371) |
| C34 | `df/dialect.rs:4829` `fit_literal`, `:5070`, `:5252`, `df/rule.rs:162` | An integer or string literal fitted to the type beside it (`UBIGINT - 1` stays UBIGINT; `'5' = n` casts the literal) | Keep: native widens UBIGINT against a literal to DECIMAL(20,0), which is slower, and casts the column instead of the literal | it is a speed gain |
| C35 | `df/dialect.rs:4517`, `:5383` | Text beside a boolean cast to BOOLEAN; a boolean compared with a number read as 0 or 1 | Refuse both | part of `DuckComparisons` |
| C36 | `df/wide.rs:209-300`, `df/fastcast.rs:5`, `:196-210`, `:311-380`, `:539-580`, `df/checked.rs:193-196`, `df/rule.rs:663`, `exec/signed_fold.rs:540` | Text read as DuckDB's integer casts read it: whitespace, `+`, underscores, fractions and exponents rounded, `0x` for the 64-bit casts only | Plain `-?[0-9]+`, and NULL (or a refusal) for anything else. Nest data is plain digits, which the fast path already covers | about 300 lines of grammar and its tests; the slow path |
| C37 | `df/literals.rs` (306 lines), `df/dialect.rs:58-59` | Two string literals joined when a newline separates them, a syntax error otherwise; `1_000` read as a number. sqlparser read the second literal as an alias, so `SELECT 'foo'` newline `'bar'` named a column. Each statement's text is rewritten before the parse | Refuse two adjacent literals; drop underscores in numbers | about 300 lines; a text pass a statement |
| C38 | `df/dialect.rs:4125-4230`, `df/duckfns.rs:795` | `TRY(x)`, NULL on failure where that is certainly DuckDB's answer | Keep as a feature, restated without "DuckDB's answer" | none |
| C39 | `df/dialect.rs:1382-1420` | `arg_max`/`arg_min`/`max_by`/`min_by` as `first_value(x ORDER BY y DESC) FILTER (...)` | Keep the spelling; a native two-column accumulator would avoid the ordering machinery | not measured |
| C40 | `df/dialect.rs:2734` | An integer `DISTINCT ON` key is the select item at that position | Native (a constant key) or refuse it | a few lines |
| C41 | `df/dialect.rs:2689` | `avg(x := v)`, `sum(arg := v)`: DuckDB's parameter names | Drop | a few lines |
| C42 | `df/dialect.rs:69`, `:2882-2930` | `f(x) EXPORT_STATE` answers the aggregate's state for the aggregates whose state is their value | Decision 7; drop unless a view uses it | about 50 lines |
| C43 | `df/dialect.rs:1421-1560`, `:1970-2135`, `:3388`, `:3545`, `df/mod.rs:477`, `listcomp.rs`, `df/asof.rs`, `df/lists.rs`, `df/session.rs:561`, `:1328`, `df/files.rs:19`, `:203`, `walk.rs:113` | DuckDB syntax and function names admitted: `FROM`-first, `GROUP BY ALL`, `ORDER BY ALL`, `QUALIFY`, `ASOF`, list comprehensions, lambdas, `if`, `ifnull`, `struct_pack`, `first`/`last`, date-part shorthands, `^` as power, `->`/`->>`, `list(x ORDER BY k)`, `range`, `generate_series`, `hive_types_autocast`, `IS DISTINCT FROM` binding | Decision 7. Each costs nothing at run time; keep what the nest views use | code only |
| C44 | `df/duckfns.rs` (1,650+ lines), `df/printf.rs` (535), `df/tojson.rs` (199) | `typeof`, `hex`, `error`, JSON paths, `from_json`, `len`, `strftime` specifiers, `date_diff` boundary counting, `regexp_replace` first match and constant-only patterns (`:1285`), negative `substr` starts, `printf`/`format`, `to_json` escaping | Decision 7. Keep the functions the views call, define each by its own fixture, drop the rest | code only |
| C45 | `df/dialect.rs:3212` | `LIMIT 1.5` rounds half away from zero | Refuse a fractional LIMIT | a few lines |
| C46 | `df/dialect.rs:2133` | `LIKE` has no escape character unless `ESCAPE` names one | Keep; native `\` escaping would change what `_` means in existing patterns | none |
| C47 | `df/tables.rs:138-210`, `df/errors.rs:84-103`, `df/session.rs:960`, `df/duckfns.rs:65-81` | Types named as DuckDB names them (`HUGEINT`, `UBIGINT`, `VARCHAR`, `STRUCT(...)`, `MAP(...)`) in `information_schema`, `typeof` and errors | One naming of any kind, written down; nuthatch's `.schema` shows it | none |
| C48 | `df/mod.rs:438` | `CREATE OR REPLACE VIEW` refuses to replace a table | Keep or drop; trivial | none |
| C49 | `df/dialect.rs:4200` `case_nullability` | A `CASE` declared nullable so the logical and physical plans agree. DataFusion's own inconsistency, worked around inside the DuckDB rule | Keep, moved out of `DuckSemantics` | none |

## MIMICRY

Drop each. Ranked by likely payoff.

| # | where | behaviour | why it is mimicry | what dropping saves |
|---|---|---|---|---|
| M1 | `df/host.rs:508` | Every footer of every segment read when a table is defined, "as DuckDB's `read_parquet` binds them all" | DuckDB's binding mechanics, not a semantic. Decision 3 settles where corruption is then noticed | 1,174 ms first pass on 6,753 segments; 341 MB of footers on QoS, a cache that thrashes at 704 MB and 2 GB (2026-11-11) |
| M2 | `df/dialect.rs:3771-3860` `decimal_intdiv`, `duck_decimal`, `decimal_output`; `IntDiv.decimal` (`:3581`) | `//` beside a scale-0 DECIMAL that "was" a DECIMAL in DuckDB (not a HUGEINT) is float division, and only then does a zero divisor raise | The same Arrow type answers two ways according to its history; `DuckComparisons` clones a node's inputs to trace it | about 120 lines and an input clone for each node holding `//` |
| M3 | `df/doubles.rs` (about 190 lines), `df/session.rs:683`, `df/checked.rs:487-500`, `df/printf.rs:146` | DECIMAL to DOUBLE by DuckDB's `TryCastDecimalToFloatingPoint`: past 2^53 with a positive scale, integer part plus fraction, rounded twice. HUGEINT is now rounded once (`v as f64`), as DuckDB 2.0 does | The rest is DuckDB's algorithm, not the correctly rounded value; the file says "not always correctly" | an analyzer pass over every plan and subquery (7 µs unchanged; in the 57.7 s deep-view group); a scalar loop with an i128 division and remainder a value, in place of Arrow's cast |
| M4 | `df/dialect.rs:3476-3495`, `:5589-5680` `hugeint_rounding`, `HugeintMark` | A float cast to HUGEINT rounds half to even, but to DECIMAL(38,0) half away from zero, though both are DECIMAL(38,0) here; a marker UDF records which was written | Two rounding modes for one type, copied from two DuckDB code paths | a marker UDF, a rule step, about 90 lines |
| M5 | `df/dialect.rs:5632-5655` `hugeint_null_test`, `df/fastcast.rs:196`, `:555-580` | `TRY_CAST(x AS HUGEINT) IS NULL` answered over DuckDB's whole 2^127 range, wider than the DECIMAL(38,0) that holds the value | It answers a question about a type Burrmill does not have | about 60 lines |
| M6 | `df/encode.rs:120-169` | Timestamps, dates, times, intervals and blobs as the Rust `Debug` text of duckdb-rs's `ValueRef` (`"Timestamp(Microsecond, ...)"`, `"Blob([...])"`) | An accident of duckdb-rs, not a format anyone designed | a `format!` a cell; decision 4 |
| M7 | `df/encode.rs:76-96` | A DECIMAL whose precision equals its scale written without an integer part (`.5`, `-.05`) | A quirk of DuckDB's VARCHAR cast | a branch |
| M8 | `df/printf.rs:146`, `:205` | `printf` formats a scaled DECIMAL as the DOUBLE it would cast to, and groups hex or octal in decimal | It loses the exact value the engine holds | through M3 |
| M9 | `df/checked.rs:1022-1060`, `df/rule.rs:162` | Shift counts outside the width give 0, as DuckDB 1.5 does, and a literal takes its partner's type | Defensible either way, but the typing table is DuckDB's. Refusing an out-of-range count is simpler | the `CheckedShifts` rule |
| M10 | `df/lists.rs:4-7` | `list_reduce` over an empty list refuses "as DuckDB does", and the lambda's result is cast back to the element type | The cast back loses precision a fold may need; NULL for an empty list is the usual answer | a cast a step |

## Neutral mentions

About 45 lines name DuckDB as a speed yardstick or design precedent and carry no behaviour:
`exec/signed_fold.rs` (6 of 7), `segment.rs` (6), `limits.rs` (3), `exec/agg.rs` (3), `lib.rs` (5),
`error.rs` (4), `df/buildside.rs` (2), `df/topn.rs`, `df/running.rs`, `df/rangejoin.rs`,
`df/rangebounds.rs`, `df/lastnonnull.rs`, `df/distinctrows.rs`, `df/distinct.rs`, `df/builder.rs`,
`df/joinedgroups.rs`, `df/transitivekeys.rs`, `df/depth.rs`, `df/fold.rs`, `plan.rs`, and
`df/session.rs:417`, where the 2,048 rows were measured on their own terms. They need rewording only
where a figure is quoted against DuckDB and the bench that made it goes away.

About 40 more are test names and fixture comments (`rounds_as_duckdb_does`,
`each_class_reads_as_duckdb_does`, `dates_as_duckdb`, `parses_as_duckdb`, "Each as DuckDB 1.5 read
it (`duck-eval`)"). Their expected values are the fixtures to freeze before DuckDB leaves the bench;
renaming them is part of writing the contract down.

Five are the parser: sqlparser's `DuckDbDialect`, wrapped as `Duck` (`df/dialect.rs:39`,
`:578-700`) and used directly in `inspect.rs:59`, `df/names.rs:282` and `df/subqueries.rs:684`. The
grammar is now Burrmill's dialect (C43); the name is sqlparser's.

## The `sqllogictest` CI gate

`yatr sqllogictest` (`yatr.toml:179-186`, a dependency of `ci` at `:197`; `.github/workflows/ci.yml:120-154`)
fetches DuckDB's `test/sql` at `v2.0.1` as data (`docs/bench/sqllogictest.sh:15`), runs every `.test`
file through `crates/burrmill/examples/sqllogictest`, and fails if any directory's **wrong** count
rises or its **pass** count falls against `docs/bench/sqllogictest-baseline.tsv`. Its 2026-12-02
baseline: 79,719 records, 12,878 pass, 7,392 refused, 247 wrong, 2,990 error, 56,212 skipped
(`docs/bench/sqllogictest.md`). It adds no `duckdb` to `Cargo.lock`, so it meets #496's letter. It
keeps DuckDB as the reference all the same, since every expected answer is DuckDB's.

How a record is judged (`examples/sqllogictest/render.rs:1-10`, `main.rs:650-665`) decides what it
guards:

- **It guards correctness** where the expected answer follows from SQL's semantics: a `query` whose
  columns are numeric, compared by value (integers and decimals exactly, floats within 1%), under
  `rowsort` or `valuesort`, so that order does not matter; and a `statement error` that DuckDB raises
  for overflow, which Burrmill must also refuse. These sit mostly in `aggregate` (882 pass), `join`
  (1,184), `optimizer` (667), `subquery` (356), `window` (336), `cte` (310), `setops` (159),
  `projection` (136), `filter` (122), `order` (103), `overflow` (94), `topn` (89) and
  `conjunction` (44): about 4,500 passes. That work found R8, R9, R10 and the `count` arity
  case, real bugs in DataFusion that DuckDB merely happened to answer right.
- **It pins conventions** wherever the expected text is DuckDB's choice rather than SQL's:
  - every non-numeric value is compared as DuckDB's `CAST(v AS VARCHAR)` text, which the harness
    writes itself (`render.rs:51`) and which a query's own casts reach through C6, C7, C15, C16
    and C17. Those five files exist largely to pass this;
  - `statement error <message>` passes only on DuckDB's message text, which pins C12 and C13;
  - a `nosort` result pins row order, and with it C18, C19, C20 and C21;
  - a numeric column still carries DuckDB's types: `/` answering 2 where the file expects 2.5 is
    a value mismatch, so C2, C3 and C22 are pinned as hard as a sum is;
  - whole directories are mostly vocabulary: `types` (2,737 pass), `function` (2,320), `cast`
    (391), `sql_export` (444), `parser` (224), `binder` (155), `pivot` (97), `peg_parser` (61) and
    `error` (60). About 6,500 passes;
  - the DDL directories (`index`, `copy`, `catalog`, `alter`, `constraints`, `update`, `upsert`,
    `merge`, `delete`, `insert`, `trigger`, `transactions`, `storage`; about 1,500 passes) mostly
    test the harness's mapping of statements onto `register_batch`, not the engine's answers.

These splits are by directory, from the baseline. The per-record split, which needs
`target/sqllogictest/records.tsv`, was not available here: inside the "correctness" directories,
some records still compare text or order, and inside `types` and `function` some compare sums.

**What it means for #496.** The gate's ratchet makes every CONVENTION and MIMICRY item above a CI
failure until `docs/bench/sqllogictest.sh --update` is run, and the `dialect` issues it feeds
(#419-#422, #425, #427-#429) push the other way, adding conventions (C6, C7, C13, C15-C17, C20,
C22, C23 all came from them). Two ways to make it consistent with the ruling:

1. **Narrow the gate to correctness.** Gate only on the value-compared, order-free records in the
   semantic directories, with expected values checked against SQL semantics rather than taken on
   trust; report the rest without gating. Retitle #427-#429 accordingly, and close the
   format-and-wording parts of #419-#425.
2. **Freeze and drop.** Freeze that correctness subset as Burrmill's own fixtures (the
   `02-oracles-in-the-bench.md` question), and stop fetching DuckDB's suite in CI.

Either way, the 247 records still marked wrong should be read for which side of that line they fall
on before anyone works them.

## Not DuckDB, for the record

`df/floatsum.rs` (exact DOUBLE `sum` and `avg`) came from nuthatch #1849, run-to-run determinism,
not from DuckDB, and stays. `df/deterministic.rs`, receipts and strict decimals are Burrmill's own.
