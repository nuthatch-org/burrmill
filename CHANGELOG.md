# Changelog

Nuthatch pins a git revision of burrmill. Each revision it adopts is tagged `vX.Y.Z` and gets an
entry here, newest first, naming what changed since the last tag. A tag makes a GitHub
Release with prebuilt binaries and nothing else (`docs/releasing.md`). The README says what a
version number promises.

A release that changes any receipt in `corpus/receipts/receipts.jsonl` says which, and why, in its
entry: a receipt someone kept stops verifying on that release (`tests/receipt_corpus.rs`).

## Unreleased

Entries are one file per PR in `changelog.d/`; a release folds them in (`changelog.d/README.md`).

## 0.5.11 - 2026-12-20

0.5.10 below was folded and its version bumped but never tagged, so this release is the first tag since 0.5.9 and carries the changes of both.
A receipt names the release that made it (`burrmill 0.5.11`) and verifies only on that release, so receipts kept from 0.5.9 or earlier do not verify on it.

- The exact integer kernel (checked 64- and 128-bit arithmetic, and the 128- to 320-bit limbs behind the exact sums) is its own zero-dependency crate, `burrmill-arith`, built by Cargo and, from the same sources, by Rattle, whose proof shows it cannot panic, loop or reach undefined behaviour. Answers and refusals are unchanged.
- A DECIMAL whose scale equals its width writes `.100` for `'0.1'::DECIMAL(3,3)::VARCHAR`, matching DuckDB (#419). Measured pass/refused/wrong/error against the checked-in DuckDB v2.0.1 suite baseline went from 13203/7580/78/2649 to 13204/7580/77/2649 overall and from 2766/1434/19/775 to 2767/1434/18/775 in `types`.
- Reduce repeated matches in NULL-aware `NOT IN` anti-joins by grouping equal subquery keys once (#622).

## 0.5.10 - 2026-12-14

- An `EXISTS` or `NOT EXISTS` of another row of the same key, TPC-H Q21's, whose asking side is estimated to fit in memory now builds its hash table on the asking rows and streams the other rows past it, instead of grouping every key's smallest and largest value first. Q21 at SF10 under a 2 GiB budget holds 0.7 GiB of process memory where it held 2.3 GiB, and its process CPU drops from 8.1 s to 6.3 s per run; the answer is unchanged (#433)
- A partial aggregate over a filter takes the filter as a selection rather than a filtered copy of the batch: its group keys, the shared projection and the accumulators read the unfiltered columns, a row the filter drops adds nothing and cannot make a checked product or sum refuse, and a batch that keeps under three quarters of its rows is filtered first as before; TPC-H Q1 and Q15 plan this way (#599)
- `x % 0` beside a float is NaN, as DuckDB's IEEE default has it, not NULL; `MAP(k, v)` with a NULL list is NULL; `map_extract` of a NULL key and `round` of a DECIMAL to a non-constant number of places are refused, not answered wrongly (test/sql/types).
- `LPAD` and `RPAD` with two arguments or an empty fill that has to pad, `greatest` and a list of arrays over arrays of different sizes, and `contains(NULL, NULL)` are refused, not answered; `%` of two DECIMALs has DuckDB's result type; an INTERVAL inside a list is quoted as a string in the sqllogictest runner's output (test/sql/function).
- `EXPLAIN ANALYZE` on a Parquet scan shows `decode_time` and, for each column the scan reads, `compressed_bytes[column]` and `uncompressed_bytes[column]` from the footer; `Engine::set_column_decode_sample(n)` (or `BURRMILL_COLUMN_DECODE_SAMPLE=n`) also decodes one row group in `n` a column at a time and shows `sample_decode_time[column]` and `sample_rows[column]`, off unless set (#607)
- `burrmill q` over a large CSV reads only the columns the statement names: a cell of any other column is still scanned for its row's length and quotes but is neither typed nor built, so `count(*)` and a grouped sum over a few of sixteen columns do less work. The columns read are typed as before, a statement that cannot name its columns (`SELECT *`, `DESCRIBE`) reads the file whole, and an engine opened with `EngineBuilder::csv_statement` refuses any other statement that reads a column it left unread (#596).
- An empty column alias (`t('')`, `WITH x('') AS ...`), a string alias with no `AS` (`SELECT i 'x'`, `FROM t 'x'`), `ORDER BY x` over two unaliased outputs `a.x, b.x` of different tables, and an ordering comparison of a VARCHAR column with a DATE or TIMESTAMP are refused, as DuckDB refuses them, where they were answered (test/sql/binder).
- `burrmill q` reads a Parquet file at an `https://` URL by a HEAD and Range reads, keeping its footer for the session, and refuses a server that does not answer Range with 206 or sends no Content-Length, naming the URL.
- `x * c <> k`, where the moved constant `k / c` does not fit the type, is true for every non-NULL `x` (and `x * c = k` false), as DuckDB answers; an ordered comparison or `IS [NOT] DISTINCT FROM` there is evaluated as written, where all of them were constant false (test/sql/optimizer).
- `TRY_CAST(a AS TINYINT) > 50` and `TRY_CAST(a AS TINYINT) IN (...)` against constants keep the cast, so a value that does not fit is NULL and drops out, where DataFusion peeled the cast off and answered for it; a cast to a wider integer is still peeled (test/sql/optimizer).
- `ORDER BY` over `GROUP BY ROLLUP/CUBE/GROUPING SETS` of columns a join holds equal no longer drops one of them from the sort, which ordered the rows with NULL keys wrongly; the key columns are read through the identity `maybe_null` under the aggregate (test/sql/optimizer).
- A parenthesized column list beside `ROLLUP`, `CUBE` or `GROUPING SETS` in a `GROUP BY` (`GROUPING SETS (a, b), (a, c)`) is refused, where DataFusion planned it as one struct key and answered with other columns NULL (test/sql/optimizer).
- Two reads of the same Parquet columns under the same filter, as TPC-H Q21 makes of `lineitem`, now decode them once: the first keeps what it reads in a buffer charged to the memory pool, and the second takes the buffer (a pool too full to hold it leaves each reading the files). Q21 at SF10 under a 2 GiB budget takes a median 4.86 s of process CPU and 728 ms where it took 6.80 s and 1,021 ms, and the pool peaks at 809 MiB where it peaked at 228 MiB; the answer is unchanged
- `reverse` keeps a grapheme cluster whole (a letter with its combining marks, an emoji sequence), as DuckDB's does, where it reversed the code points; `round` of an integer to a negative number of places whose answer is past the type (`round(9223372036854775807::BIGINT, -19)`) is an error, not `0`; `printf` groups digits with `'`, `_` and `.` (`%'d`, `%_d`, `%.d`); `format('{:.3}', 0.0)` is `0.00`; `TRIM` of three arguments and `<=>`, DuckDB's cosine distance, which was read as a NULL-safe equality, are refused (test/sql/function).
- Allow unqualified ORDER BY on columns merged by USING and NATURAL joins (#615).

## 0.5.9 - 2026-12-12

- More `WITH` forms DuckDB plans are planned here. Two unaliased scalar subqueries in one select list (`SELECT (SELECT count(*) FROM t WHERE a = 1), (SELECT count(*) FROM t WHERE a = 2)`) were refused for naming both `(<subquery>)`; a repeated column in a subquery under `EXISTS` or `IN` is renamed as one at the top level is; `SELECT x, *` over an unaliased derived table that has an `x` of its own answers `x` and `x_1` where it was refused; fewer column aliases than columns (`FROM cte t(z)` over two columns) rename the first and keep the rest; and a `WITH` in a subquery may reuse the name of an outer one. A name twice in one `WITH` and a CTE that reads its own name where no table has it now fail with DuckDB's `Duplicate CTE name` and `Circular reference to CTE`. A negated float NaN keeps the sign bit it had, so `-x` over NaN is still the one NaN above every number, where Arrow ordered it below them all and `WHERE (-x) > 0` dropped it (`rewrite_nan_null.test`). In DuckDB's sqllogictest, `cte/` goes from 330 pass, 161 refused, 0 wrong, 42 error to 342 pass, 161 refused, 0 wrong, 30 error, `optimizer/` from 667 pass, 19 wrong, 77 error to 671, 17 and 75, and the suite from 13,090 to 13,121 passing, 2,694 to 2,664 errors and 135 to 133 wrong (#425).
- The `burrmill` command line is easier to start with. A refused statement's message now says what to do next, a bare relative Parquet path such as `'my.parquet'` in a `FROM` clause now opens the file in the current directory, and `install.sh` falls back to another temporary directory when `TMPDIR` is unusable. CI has a new quickstart job that runs `scripts/quickstart.sh` (#550).
- A string column read above a join only through predicates on its values, such as TPC-H Q14's `p_type LIKE 'PROMO%'`, is replaced by those predicates' answers below the join, and over a Parquet scan they are answered once per dictionary entry: Q14's join table at SF1 drops from 13.4 MB to 5.8 MB (#555)
- `DESCRIBE` and `SUMMARIZE` of a query or a table, as DuckDB answers them. `DESCRIBE` reads the schema of the statement planned under `LIMIT 0`, no data; `SUMMARIZE` gives DuckDB's twelve columns in its order. Up to 100,000 rows `approx_unique` and the quartiles are computed exactly instead of estimated; past that they are sketches (`approx_distinct`, `approx_percentile_cont`) that run in constant memory, so no column is held whole (`docs/sql.md` lists where that differs from DuckDB).
- The DataFusion path no longer compacts string views directly under the cast to offsets that a hash repartition or a sort runs over, since the cast copies exactly the rows. `CompactViewsExec` nodes across the 22 TPC-H plans go from 38 to 24, and no timing or pool figure moved (`docs/bench/compactviews-under-cast.md`).

## 0.5.8 - 2026-12-11

- Checked `SUM` and `AVG` over integers and decimals add a batch into per-group `i128` slots, four sets dealt to rows in turn, when there are at most 1,024 groups and every value is under 2^100, then fold each group into its wide total once. TPC-H Q1 query time at SF10 (8 threads, 2 GiB, best of 8 runs, 4 interleaved pairs) went from a best of 594 to 625 ms (load1 10.2 to 10.9, noisy) to 557 to 582 ms, and process CPU from 36.6 to 38.5 s to 34.2 to 35.8 s for the same 8 runs; answers are unchanged.
- CLI: `burrmill --version` / `-V` prints `burrmill X.Y.Z, datafusion N` (a receipt's `engine`); `--help` / `-h` print usage to stdout and exit 0; `--format json` to stdout ends with a newline. (#571, #572, #573)
- `burrmill q` and the shell read a path with `*`, `?` or `[` in it as a glob: every matching Parquet, CSV or JSON file, sorted, is one table named after the pattern's stem without its glob characters (`people*.parquet` is `people`) or by `NAME=PATTERN`. A pattern that matches nothing, or files of more than one format, is refused naming the pattern. `EngineBuilder` gains `parquet_files`, `csv_files` and `json_files`.
- The DataFusion path no longer compacts string views under a filter or a `count`/`sum`/`avg`/`min`/`max` aggregate, since those keep no batches. `CompactViewsExec` nodes across the 22 TPC-H plans go from 84 to 40 (`docs/bench/compactviews-cut.md`).
- A CSV whose first and second lines are all text is read with a header when every first-line name is a valid identifier and none repeats, so `name,city` over `ann,sofia` names its columns; a first line that is not (`Ivan Petrov`, `a@b.c`, a repeat) is still data. `burrmill` takes `--header` and `--no-header` to say it, and `EngineBuilder::csv_header` the same. A column with a single cell that does not read as its type, among at least two that do, keeps the type, so a bad cell in a short file is refused at its row as in a long one. A CSV row with extra fields is refused at its own row, and the count of "more" is the rows with extra fields; the header's width, or else the commonest, is the one a row is held to (#569, #570).
- A CSV or JSON file of 16 MiB or more is read from disk as up to four byte ranges on separate threads, and a decimal cell is no longer parsed under the comma locale or as a date when it cannot read as one. For `SELECT count(*)`, a returnflag/linestatus group-by and a ship-date filter over an 8,000,000-row, 1.05 GB lineitem CSV, the CLI's best of 5 interleaved runs went from 1.70, 1.75 and 1.70 s to 1.46, 1.51 and 1.48 s (load1 10.5 to 11.0, noisy); over a 40,000,000-row, 5.27 GB file process user CPU went from 44.6 to 46.1 s to 42.0 to 43.4 s in 5 alternating runs, and wall time was not separable from the load. Answers are unchanged, and DuckDB 2.0.1 still reads the same files in 0.48 to 0.56 s and 3.5 s.
- A DECIMAL product of a 64-bit operand and a 64-bit whole number keeps to 18 digits, and an overflowing `+`, `-` or `*` on DECIMAL refuses with DuckDB's `Out of Range Error: Overflow in ... of DECIMAL(p,s)` as its first line. In DuckDB's `test/sql/types`, wrong answers go from 28 to 26, passes from 2747 to 2754 and errors from 789 to 784; the suite's wrong answers go from 137 to 135 (#419).
- A Parquet row filter on a string column that every column chunk of the file dictionary-encodes is answered once per dictionary entry in the reader, not once per row on decoded strings: the reader returns the column as keys over the chunk's dictionary, each conjunct that reads only that column is evaluated on the entries and taken by key, and the column is cast back to strings for the rows that stay. A column the file did not dictionary-encode, or a conjunct that reads another column too, is filtered as before. `EXPLAIN ANALYZE` shows `pushdown_dictionary_batches` on the scan. At SF10, TPC-H Q19's `lineitem` scan (`l_shipmode`, `l_shipinstruct`) goes from 0.62 to 0.71 s of `row_pushdown_eval_time` down to 0.33 to 0.48 s, and the query from 4.05 s of process CPU per run to 3.07 to 3.60 s (three pairs, host load 11 to 13, so noisy). The answers are the same as DuckDB's at SF1 and SF10. The vendored `burrmill-parquet-source` gains the metric `pushdown_dictionary_batches`. (#574)
- A Parquet string column that a filter only compares (equality, `IN`, `IS NULL`, a `LIKE` with no leading wildcard) stays a dictionary through that filter: the reader keeps a dictionary-encoded column as keys over one dictionary, the filter answers once per dictionary entry, and the column is decoded for the rows that stay (`df/dictionary.rs`). At SF10 the `lineitem` scan of TPC-H Q12 takes about a quarter less CPU; the query's time is unchanged within noise (284 ms), and Q16's is about 5% lower (`docs/bench/tpch.md`). The vendored `burrmill-parquet-source` gains `ParquetSource::with_dictionary_strings`. No answer changes.
- A float cast to an integer rounds ties to even (`2.5::DOUBLE::BIGINT` is 2, as DuckDB's), where Arrow rounded them away from zero; a NaN written as text is `nan`, for FLOAT as well as DOUBLE; and `VALUES (0.5::DOUBLE), (1.5)` is a DOUBLE column, where DataFusion made it `DECIMAL(30,15)`. On DuckDB v2.0.1's sqllogictest suite: pass 13090 -> 13099, wrong 135 -> 132, error 2694 -> 2688, refused 7588 -> 7588; `test/sql/types` wrong 26 -> 23 (#419).
- The final aggregate's merge of checked sums and exact `SUM`/`AVG` of DOUBLE asks the cache for the next 16 rows' group slots, and adds single-value state rows of DOUBLE without a range check per value. A 1e7-row, 1e6-key `GROUP BY` with `avg` over DOUBLE (8 threads, 2 GiB, best of 5, 3 interleaved pairs, load1 11 to 12, noisy) went from 276 to 281 ms to 227 to 241 ms; the same group-by with integer sums stayed within noise (144 to 161 against 139 to 158 ms); answers are unchanged.
- A filter of several comparisons (TPC-H Q6's) takes its output rows from the batch it already shrank to the survivors, instead of building a row index, a mask over the input and a second filter of the input: Q6 at SF10 went from 250-268 ms to 214-229 ms best of 5 at 8 threads (4 interleaved pairs, host load1 7.4 to 9.3, DuckDB 140-162 ms in the same session), and every answer matches DuckDB at SF1 and SF10.
- A semi or anti join on a key with a `<>` beside it, as TPC-H Q21's `EXISTS` and `NOT EXISTS` are, joins each key's smallest and largest value instead of every row when the key is in order in the files, the build side is too large for a hash join and a spill directory is set. Q21 at SF10 no longer sorts and spills for it.
- README: lead with correctness, overflow errors and receipts; speed claims against DuckDB removed until measured.
- A replay's later small batches (a spiller's reservation under a sixteenth of the pool) may reach a bounded part of the reserve instead of being refused when other spillers hold the pool; df_spilljoin's two single-thread tests run on two threads again (#581).
- A hash join builds on the side the footers' row counts say gives far fewer rows, where both sides' estimates are from statistics alone (row counts, min/max, a dictionary's value count for a column a filter names): TPC-H Q8 at SF10 builds on the 122.4K-row `lineitem` side, collected, not on 4.56M orders, and its pool peak falls from 241 to 51 MiB. Answers are unchanged (#517).
- A row `IN`, `NOT IN`, `ANY` or `ALL` over a multi-column subquery with columns on the left, `WHERE (a, b) IN (SELECT x, y FROM t)`, is answered in a `WHERE` condition of its own. The 0.5.7 entry above ("a row `IN`, `ANY` or `ALL` over a multi-column subquery is answered") held only for constants on the left: with a column the rewrite's scalar subquery read it from outside, and the statement failed with "Physical plan does not support logical expression ScalarSubquery". Such a condition is now `EXISTS`, or `NOT EXISTS` of the rows that do not compare true, so the planner makes a semi or anti join, with DuckDB's NULLs on either side (`(a, b) NOT IN` is true only where every comparison is false). A subquery that selects plain columns and reads an outer column by a qualified name (`o.a`) answers too, which DuckDB refuses. In a select list, `OR`, `NOT` or `CASE`, a row of columns over a subquery is still refused. On DuckDB v2.0.1's sqllogictest suite: pass 13099 -> 13101, wrong 132 -> 132, error 2688 -> 2689, refused 7588 -> 7585; `test/sql/subquery` pass 420 -> 422, wrong 0 -> 0 (#568).
- A group-by that runs one group at a time over ordered files finds its group boundaries and keys with the comparison kernels over each batch, not a row-by-row walk that built a `ScalarValue` per group; TPC-H Q21 at SF10 (two such operators over `lineitem`) took 1,126 to 1,631 ms against 1,440 to 2,266 ms before, best of 5 in alternating runs at a load of 9 to 12 (noisy host); the two operators' `elapsed_compute` summed over partitions fell from 6.33 s to 3.52 s. (#577)
- A scan cuts its batch below 8,192 rows when the columns it reads are wide and the memory budget is small (a share of a thread's part of the pool, never under 256 rows), so a wide table no longer overruns the pool one batch at a time. Narrow scans, and any scan with no budget, keep 8,192; TPC-H's plans are unchanged.
- `test/sql/function`: wrong answers fall from 57 to 30 (the suite's from 165 to 137, with `peg_parser/` 3 to 2; `function/` passes 2,361 to 2,385 and errors 279 to 282, the suite's passes 13,058 to 13,083 and errors 2,696 to 2,699, measured with `docs/bench/sqllogictest.sh --update` at v2.0.1). `round` of a DOUBLE reads the stored value (2.675 rounds to 2.67), keeps it past 22 places and gives 0 below -308, where it was NaN; `overlay` with a negative FOR is as if none were written; `SIMILAR TO` matches the whole text; an empty `split_part` delimiter splits between characters. Refused as DuckDB refuses: chained comparisons (`1 < 2 < 3`), an `array_length` dimension out of range, a NULL element in `array_distance`, a quotient that leaves the type of narrow integers (`(-128)::TINYINT // -1`, and `//` of two TINYINT, SMALLINT or INTEGER now has that type), `printf('%c', 255)`, `flatten` of a list of scalars, `concat_ws` of nested lists, and `week` of an INTERVAL. The three `printf('%c')` records now fail with a different message than DuckDB's, so they are counted as errors, not wrong (#420).
- The sqllogictest runner prints `list_zip`'s result as DuckDB does: a tuple, not a struct with fields named `1`, `2`, and a TIME or TIMESTAMP inside a list, struct or map in quotes. This is a change to the runner only; the engine's answers are the same. In DuckDB's sqllogictest, `function/` goes from 2,330 pass, 2,181 refused, 90 wrong, 279 error to 2,361 pass, 2,182 refused, 58 wrong, 279 error, `sql_export/` from 4 wrong to 3, and the suite from 13,012 to 13,044 passing and 208 to 175 wrong (#420).
- `test/sql/types`: wrong answers fall from 31 to 28 (the suite's from 175 to 171, and `function/`'s from 58 to 57). `concat` of several lists, written as text (`[42][43]`), is refused, `concat` of one list is that list, and a STRUCT cast to field names that differ only in case, which filled the field with NULL, is refused (#419).
- `test/sql/window`, wrong answers first: `bit_xor` over a frame with no row is NULL (it was 0); `nth_value(x, n)` with a literal `n` below 1, and `lead`/`lag` with a NULL offset such as `try_cast('bad' AS BIGINT)`, are NULL; `lead`/`lag` by 0 are the row's own value, NULL included. `IGNORE NULLS` and `RESPECT NULLS` on a non-window call or a windowed aggregate are refused in DuckDB's words. `SELECT ... WINDOW w AS (...)` with no `FROM` reads, `WINDOW a AS b` is read, and a window defined outside a subquery is not visible inside it. In DuckDB's sqllogictest, `window/` goes from 358 pass, 116 refused, 7 wrong, 92 error to 372 pass, 117 refused, 1 wrong, 83 error, and the suite from 13,044 pass, 7,587 refused, 171 wrong, 2,705 error to 13,058 pass, 7,588 refused, 165 wrong, 2,696 error. Still refused or erroring: `rank`, `cume_dist` and `row_number` with `ORDER BY` in the call, `EXCLUDE CURRENT ROW | GROUP | TIES`, and `first_value(x ORDER BY y IGNORE NULLS)`; `nth_value(i, 1 // 0)` still answers where DuckDB reports a division by zero (#427).
- Keep a join's filter in the reader when the join's build side is a scan that a small build elsewhere in the plan already cuts: TPC-H Q7 at SF10 gets 1.21M rows out of its `orders` scan, not 15.00M, and its join builds 52 MB, not 773 MB (#523)
- `EXPLAIN ANALYZE` now shows `elapsed_compute`, `input_rows`, `output_rows` and `bytes_copied` for `CastViewsExec`, `CompactViewsExec`, `CancelExec` and `GatherExec`, and string views that already hold no more than twice the bytes their rows reference are no longer copied again by `CompactViewsExec` or `GatherExec`: TPC-H Q10 at SF10 copies 1.32 GB instead of 1.67 GB across the four operators.

## 0.5.7 - 2026-12-08

What changed since 0.5.6 (#420, #422, #425, #428, #433, #472, #517, #522, #523, #524, #525, #538):

Spilling to disk is now on by default: `burrmill-bench tpch` spills to a temporary directory unless `SPILL` is a path or `SPILL=off`. The TPC-H Q12 slowdown at SF10 is fixed (#538): 654, 719, 760 ms before and 386, 370, 444 ms after (8 threads, median of 5, three runs of the old and the new binary).

- A recursive term of another type than its seed is cast to the seed's types. A checked `SUM` is DECIMAL(38,0) where the seed's `1` is BIGINT, and the statement was refused at planning (`field data type differs`) where DuckDB widens it; it now answers, and a value that does not fit the seed's type fails the cast instead of wrapping. In DuckDB's sqllogictest, `cte/` goes from 318 pass, 161 refused, 0 wrong, 54 error to 330 pass, 161 refused, 0 wrong, 42 error, and the suite from 13,000 to 13,012 passing at 208 wrong (#425).
- A join keeps its hash join under a spilling budget when the filters under its build side keep few rows. The build side was sized by the bytes of the files it scans, so TPC-H Q12 at SF10, building on `lineitem` (2.5 GB) under a ship mode, two dates compared with each other and a year of receipt dates, became a sort-merge join that sorts `orders` whole too, and held 656 MiB in the pool against 25 MiB as a hash join. A filter now scales that size: a column equal to a literal keeps a tenth of the rows, a column compared for order with a literal or another column a half, and anything else all of them. Q21's `NOT EXISTS` over `lineitem` is still over the limit and still spills. Q12 at SF10, 8 threads, median of 5 on a machine with a load of 20-30, three runs of the old and the new binary one after the other: 654, 719, 760 ms before and 386, 370, 444 ms after.
- A grouped aggregate whose input is already ordered by the group key runs one group at a time. Every row group's `sorting_columns` has to name that key as the leading ascending sort and report no nulls in it, and the row-group minima and maxima have to follow; otherwise the column is read, and a null or a step backwards stays on the hash aggregate. Files are read as contiguous ranges of the key, and a key that crosses from one range into the next is combined from the partial states. The operator holds the open group and one batch and does not spill; the pool is charged for that, and a budget that cannot spare it refuses the statement.
- `list_sort` and `array_sort` over a list of INTERVALs order by normalized length (a month is 30 days, a day 24 hours), as ORDER BY does and as DuckDB's `list_sort` does; equal values keep the order given. `EXTRACT(microsecond | millisecond FROM interval)` keeps the fraction of a second instead of whole seconds. In DuckDB's sqllogictest, `function/` goes from 100 wrong answers to 90 and the suite from 229 to 219 (#420).
- A final aggregate reading a spill back asks for the next batch on a reservation of a few dozen KiB. The pool still subtracts its whole reserve from that request, so with 8,192-row batches the batch (~1.5 MB) was refused on one schedule while the memory was free, and answered on the next. A request of at least 256 KiB on a reservation still under 256 KiB may use what is actually free. A sort that holds nothing may take one request up to an eighth of the pool when that batch is larger than its share.
- A budgeted statement reads 8,192-row batches, DataFusion's own, where it read 2,048. The pool charges each batch for the bytes it holds, so a larger batch is a larger reservation and a statement still stops at its budget.
- A Parquet scan evaluates its predicate in the reader only when that filter should drop most rows before the other columns are decoded: a dynamic filter from a small build side, a join filter that reaches the scan through another join from a build at most an eighth of the scan, a direct join's filter that spares a text column, or an equality or range on the scan's leading sort column. Other predicates stay on the filter above the scan. Row groups and pages are still pruned from statistics.
- `burrmill-bench tpch` spills to a temporary directory unless `SPILL` is a path or `SPILL=off`. TPC-H Q21 at SF10 does not fit in the default 2 GiB budget with nowhere to spill; with a directory it does, as a sort-merge join.
- Deterministic mode refuses a `LIMIT` over a `UNION` whose branch holds a failing cast or exact arithmetic inside a subquery (`IN (SELECT CAST(big AS INT) ...)`), not only in the branch itself. The subquery is built before the limit can stop the branch, so at eight threads the cast failed on one run and answered on the rest.
- A shared subquery the pool cannot hold is rebuilt by one reader at a time. The readers used to run together, and with 8,192-row batches their copies of a wide column crossed the budget on some runs even when each reader alone fit.
- A filter evaluates its conjuncts one at a time, cheapest per row it drops first, and does not evaluate a later conjunct on a row an earlier one already rejected. The order starts from the selectivity guess and then follows the share each conjunct actually keeps. A conjunct that can fail, or a volatile one, stays in `FilterExec`, whose own short-circuit decides whether it runs. An `OR` is the same, branch by branch, a matching branch first. Two comparisons, a date range, stay in `FilterExec` too: the first keeps about half the rows, and copying that half costs more than the second comparison. TPC-H Q14 at SF10, 8 threads, was 6–7% slower with the copy. At SF1, 8 threads, best of 5, Q1 stays 108–113 ms (one conjunct, still `FilterExec`) and Q6, Q12 and Q19 stay inside the run-to-run spread of the old filter; the filter's own CPU in one `EXPLAIN ANALYZE` fell from 131 ms to 119 ms on Q6, 118 ms to 89 ms on Q12 and 153 ms to 128 ms on Q19's `lineitem` filter. At 1 thread Q12 went from 201 ms to 186 ms.
- A row `IN`, `ANY` or `ALL` over a multi-column subquery is answered (#422).
- sqllogictest: fewer wrong answers and errors in `test/sql/sql_export` (#428).
- TPC-H Q6 at SF10 compares a date's whole-day bound as dates (#433).
- A HAVING's groups filter is evaluated first in a scan's row filter (TPC-H Q18, #472).
- `burrmill-bench` gains the #517 harness: Nuthatch's query shapes against the pinned DuckDB 2.0.1 CLI (the `nuthatch-bench` task; raw output in `docs/bench/nuthatch-517`).
- Wrong answers in DuckDB v2.0.1's sqllogictest suite are 208 (the committed baseline, `docs/bench/sqllogictest-baseline.tsv`), down from 229 at 0.5.6.

A receipt still verifies only on the release that made it. `corpus/receipts` and `demo/receipt.json`
are regenerated for 0.5.7: every receipt's engine string and digest change; every statement, input
and answer is unchanged.

## 0.5.6 - 2026-12-04

What changed since 0.5.5 (#511, #520):

- A correlated top-N list subquery for a constant or filtered outer key ranks only that key's rows: the semi join on the keys moves beneath the window, so one pool's top 5 swaps no longer sorts every swap row (#519). Only where the nodes it passes cannot fail or vary, and a window's functions are all `row_number`, `rank` or `dense_rank`; otherwise the plan is as before.
- Deterministic mode refuses a LIMIT over a UNION whose branch holds any cast that can fail (DATE, INT, DECIMAL32/64/128/256, ...) or exact integer or DECIMAL arithmetic (`+ - * %`), not only a DECIMAL128/256 cast: DATE, multiply overflow and modulo by zero answered at one thread and failed at two or more. A cast that widens is spared, and the message says what is checked (#508). The guard is a deny-list of the functions known to fail, so a new fallible rewrite function could slip past it, and deterministic mode is not claimed to be repeatable for every statement.
- Wrong answers in DuckDB v2.0.1's sqllogictest suite are unchanged at 229 (the committed baseline, `docs/bench/sqllogictest-baseline.tsv`).

A receipt still verifies only on the release that made it. `corpus/receipts` and `demo/receipt.json`
are regenerated for 0.5.6: every receipt's engine string and digest change; every statement, input
and answer is unchanged.

## 0.5.5 - 2026-12-03

What changed since 0.5.4 (#420, #425, #427, #503):

- Wrong answers in DuckDB v2.0.1's sqllogictest suite fall from 264 at 0.5.4 to 229 (the committed baseline, `docs/bench/sqllogictest-baseline.tsv`).
- Deterministic mode refuses, at every thread count, a `LIMIT` over a `UNION` when a branch contains a DECIMAL cast (#503). The check is that broad: it also refuses casts that cannot overflow. Other expressions that can fail are not covered, so deterministic mode is not yet repeatable for every statement (#508).
- `test/sql/cte`: wrong answers fall from 8 to 0 and errors from 166 to 54, `USING KEY` and `ORDER BY` or `LIMIT` on a recursive union being refused as DuckDB does (#425).
- `test/sql/window`: a window that starts from a named one (`OVER (w ORDER BY x)`, `WINDOW b AS (a ...)`) keeps the base's `PARTITION BY` and `ORDER BY`, and overriding either, copying a window with a frame, a duplicate name or a missing base is DuckDB's error (#427).
- `test/sql/window`: a frame's `EXCLUDE NO OTHERS` reads as the frame it follows; `EXCLUDE CURRENT ROW`, `GROUP` and `TIES` are refused by name (DuckDB's words for `lead`, `lag`, `row_number` and the rank functions) rather than as a syntax error (#427).
- `test/sql/window`: wrong answers fall from 17 to 7 and errors from 138 to 92; the suite's wrong answers from 239 to 229 (#427).
- `test/sql/function`: wrong answers fall from 117 to 100, and the suite's from 264 to 247 (#420).
- `ORDER BY` an INTERVAL orders as DuckDB compares: `1 month` before `31 days`.
- `length` of a list is its element count and `cardinality` its outer count; `epoch` of an INTERVAL counts a year as 365.25 days.
- `list_has_any` and `list_has_all` of a NULL list are NULL and ignore NULL elements; `list_intersect` and `flatten` leave NULLs out.

A receipt still verifies only on the release that made it. `corpus/receipts` and `demo/receipt.json`
are regenerated for 0.5.5: every receipt's engine string and digest change; every statement, input
and answer is unchanged.

## 0.5.4 - 2026-12-02

Prebuilt `burrmill` binaries for five targets, as a GitHub Release. What changed since 0.5.3 (#487, #490, #491, #492):

- Wrong answers in DuckDB v2.0.1's sqllogictest suite fall from 376 at 0.5.3 to 264 (the committed baseline, `docs/bench/sqllogictest-baseline.tsv`).
- `test/sql/cast`: wrong answers fall from 83 to 0 (#487).
- Parser tests: wrong answers fall from 19 to 1 (#491).
- `test/sql/types`: wrong answers fall from 49 to 43 (#490).
- Explicit MARK join conditions DuckDB cannot plan are refused in DuckDB's own words (#492).
- Receipts made on 0.5.3 do not verify on 0.5.4: the engine string is now "burrmill 0.5.4".

Engine (`burrmill`, feature `datafusion`)

An explicit MARK join whose condition DuckDB 2.0.1 itself cannot plan (a conjunction with an ordering comparison or `IS DISTINCT FROM`, an `OR`, a `NOT`) fails with DuckDB's words, `Unsupported explicit MARK join conditions`, where it was refused as unsupported syntax. Other `JOIN BY (TYPE MARK)` joins are still refused by name. In `test/sql/join` passes rise from 1178 to 1184, with wrong answers unchanged at 1 (#423):

- The one wrong, `asof/test_asof_join_doubles.test:296`, is the file's own expectation: DuckDB 2.0.1 returns the NULL row first under `ORDER BY ... NULLS FIRST`, as burrmill does, and the file lists it last.

In `test/sql/types`, wrong answers fall from 49 to 43 (#419):

- A HUGEINT or DECIMAL(19..38, 0) cast to DOUBLE rounds once, to the nearest value, as DuckDB 2.0 does; 1.5 rounded twice.
- The product of two DECIMALs has the operands' widths added, `DECIMAL(5,2)` for `DECIMAL(2,1) * DECIMAL(3,1)`, where Arrow's has one more.
- `TIMESTAMPTZ` and `TIMESTAMP WITH TIME ZONE` are a timestamp in UTC, shown as `2021-11-15 02:30:00+00` and typed `TIMESTAMP WITH TIME ZONE`; they were read as a plain TIMESTAMP.

A receipt still verifies only on the release that made it. `corpus/receipts` and `demo/receipt.json`
are regenerated for 0.5.4: every receipt's engine string and digest change; every statement, input
and answer is unchanged.

## 0.5.3 - 2026-12-01

Prebuilt `burrmill` binaries for five targets, as a GitHub Release. What changed since 0.5.2 (#484, #485, #486):

- Security: pseudonymised mode no longer sends the raw values of a column it withholds when the statement is written FROM-first (#475). 0.5.2 and earlier are affected; update.
- TPC-H Q10 at SF10 runs at 1.71x to 1.84x DuckDB 2.0.1, from 2.37x to 2.45x.
- Wrong answers in DuckDB's sqllogictest suite fall from 411 to 376.
- Receipts made on 0.5.2 do not verify on 0.5.3: the engine string is now "burrmill 0.5.3".

The tab (`burrmill-wasm`, `demo/`)

- Security: pseudonymised mode checks a FROM-first statement as the `SELECT` the engine runs it
  as (#475). `FROM t`, `FROM t LIMIT 5`, `FROM t AS s`, `(FROM t)` and `WITH x AS (FROM t) FROM x`
  parsed with an empty projection, so the withheld-column check saw no star, `admits` was true,
  and the engine ran `SELECT * FROM t` and sent an unmarked column's raw values (an email, in the
  test). `inspect::parse` now hands every walk the statement with FROM-first rewritten as the
  engine rewrites it, by the same function, so these are withheld as `SELECT * FROM t` is.

Engine (`burrmill`, feature `datafusion`)

- Cut wrong answers in DuckDB's `test/sql/parser` from 19 to 1 (#426): two string literals with a
  newline between them are one (`'foo'` newline `'bar'` is `foobar`) and on one line, past a block
  comment or around a dollar-quoted literal are a syntax error, where the second was the first's
  alias; `1_000_000` and `1_2.1_2E1_0` read their digit separators, and `'0x0__F'::INT` refuses a
  doubled one; `typeof(-128)` is `INTEGER`; `SELECT 1 year` (the interval units, `filter`, `over`,
  `escape`, `asof` and their kind) is a syntax error, as `SELECT 1 AS year` is not; and
  `TIMESTAMP(3) WITH TIME ZONE` refuses. Left: the harness compares `1_000_000_000` as text.
- Text cast to a list reads DuckDB's list syntax (#424): `'[a, "b,c"]'::VARCHAR[]` is two elements,
  with quotes, escapes, nested brackets and `NULL` read as DuckDB reads them, and a text that is not a
  list refuses (NULL under `TRY_CAST`). It answered one element holding the whole text. Lists of
  text or integers, nested or not; other element types are unchanged.
- `^` is power, as DuckDB's is, and binds tighter than `*`: `2::DOUBLE ^ 81` answered 83, the bitwise
  XOR.
- A DOUBLE cast to VARCHAR is written as DuckDB writes it: `1e+100`, not `1e100`, and positional
  notation to 15 digits (`1000000000000000.0`).
- A DOUBLE cast to FLOAT refuses a finite value past FLOAT's range (NULL under `TRY_CAST`) where it
  answered infinity.
- A text integer with an exponent past 16 bits (`'1e-100000'::INT`) refuses, as `'1e100000'` did.
- A text cast to a list whose element is not nullable refuses a `NULL` part like a text that is not a
  list (NULL under `TRY_CAST`), where it failed inside the array builder (#424).
- Cut wrong answers in DuckDB's `test/sql/function` from 151 to 117 (#420): `concat_ws` flattens
  list arguments and skips NULL elements; `substr` refuses an offset or length outside 32 bits;
  `regexp_extract` refuses a group index the pattern lacks or a non-constant one, and a NULL group
  is empty; `regexp_replace` refuses an unknown option or a replacement naming a missing group
  (it kept the string) and takes `l` as a literal pattern.
- `FROM t` in a branch of a set operation is `SELECT * FROM t`, as DuckDB reads it: the rewrite
  looked only at a query's own body, so `FROM t UNION ALL FROM t` answered no columns.
- A Parquet scan whose only dynamic filters are from joins that probe it directly, and whose other
  columns are all fixed-width, now leaves an equality with a literal to the filter above the reader
  as well (#433). TPC-H Q10's `lineitem` scan, with `l_returnflag = 'R'` and its join's filter,
  took 7.14 s of CPU in the reader at SF10, 2.64 s of it the row filter, and 1.25 s read whole.
  Of the 22 TPC-H scans only Q10's and Q19's `lineitem` change; Q19's time does not.
- An inner join building on one unfiltered scan that holds text now builds on the other side,
  collected, where that is one filtered scan of fixed-width columns guessed at no more than twice
  what the first reads (#433). Q10 built on all 1.5M customers, 356.5 MB at SF10; it now builds on
  a quarter's 573.2K orders, 16.7 MB, and their filter cuts the `customer` scan to 427.0K rows. Of
  the 22 TPC-H plans only Q10's changes. Q10 at SF10 went from 655–683 ms to 492–510 ms, from
  2.37x–2.45x DuckDB 2.0.1 to 1.71x–1.84x.

A receipt still verifies only on the release that made it. `corpus/receipts` and `demo/receipt.json`
are regenerated for 0.5.3: every receipt's engine string and digest change; every statement, input
and answer is unchanged.

## 0.5.2 - 2026-11-29

Prebuilt `burrmill` binaries for five targets, as a GitHub Release. What changed since 0.5.1 (#481, #482):

- A DECIMAL width outside 1 to 76, a negative scale or a scale past the width is now a Binder Error at bind time.
- TPC-H Q7 and Q2 run faster at SF10: a join whose build side a join above filters is collected.

Engine (`burrmill`, feature `datafusion`)

- A DECIMAL's width and scale are checked as written, at bind time, wherever a type is written
  (a cast, `TRY_CAST`, `::`, a typed literal, a list or struct field) (#476). DataFusion narrowed
  the width to a `u8` and the scale to an `i8` before it checked either, so `DECIMAL(10,255)`
  became scale -1 and answered `CAST(1 AS DECIMAL(10,255))` as `00`, `DECIMAL(10,256)` became
  scale 0, and `DECIMAL(266,2)` became `DECIMAL(10,2)`. `to_json` of such a value panicked, and
  `div` answered 15 for 150 / 1. A width outside 1 to 76, a negative scale and a scale past the
  width are now a Binder Error, as DuckDB words them where it has words for them ("DECIMAL type
  scale cannot be greater than width"). Inside the engine, `to_json`, the cast of a DECIMAL to an
  integer and strict decimals no longer assume a scale in range: a negative scale is written as a
  whole number by `to_json` and refused by strict decimals, where it was read as 0, and casting a
  DECIMAL(38,38) to an integer, which overflowed doubling the remainder (a panic in a debug
  build), rounds.

- A partitioned inner hash join is collected where its build side reads at most a 16th of what
  its probe side reads and a join above it probes on one of its columns, whose dynamic filter
  then cuts what it builds (#433). TPC-H Q7 joins `lineitem` to all 100K suppliers and its orders
  to all 1.5M customers, which the joins to its two nations cut to 8.01K and 120.5K; partitioned,
  the filters those joins put on the `lineitem` and `orders` scans were a `CASE` over each row's
  repartition hash, 1.14 s and 0.86 s of row-filter CPU at SF10, against 0.31 s and 0.12 s
  collected. A hash join's build side now starts its input when the join first polls it, not when
  the plan starts, so a collected build side's scan opens its files after the joins above it have
  built. Q7 at SF10 went from 588–604 ms to 487–535 ms, from 2.05x–2.38x DuckDB 2.0.1 to
  1.75x–1.85x, and Q2 from 149–155 ms to 109–112 ms. The plans of Q2, 5, 8, 9, 11 and 21 change
  too, at SF1 and SF10.

A receipt still verifies only on the release that made it. `corpus/receipts` and `demo/receipt.json`
are regenerated for 0.5.2: every receipt's engine string and digest change; every statement, input
and answer is unchanged.

## 0.5.1 - 2026-11-28

Prebuilt `burrmill` binaries for five targets, as a GitHub Release. What changed since 0.5.0 (#477, #478, #480):

- A statement the parser cannot finish in bounded time or stack now returns an error quickly.
- Type nesting is bounded (64 deep is allowed).
- A lone CUBE, ROLLUP or GROUPING SETS is capped at 4096 grouping sets.
- Receipt normalisation parses a receipt's statement under the same budget and bounds as a query.

Engine (`burrmill`, feature `datafusion`)

- A hash join's dynamic filter on a Parquet scan the join probes directly, through filters,
  projections and repartitions alone, is left to the join rather than evaluated in the reader
  (#433). TPC-H Q3's `lineitem` and `orders` scans held the filters of the joins straight above
  them, and in the reader took 2.59 s and 1.03 s of CPU at SF10, 1.28 s and 0.43 s of it the row
  filter. Q3 at SF10 went from 593–629 ms to 387–397 ms, from 2.60x–3.01x DuckDB 2.0.1 to
  1.66x–1.82x; of the other plans that change, Q11 went from 1.86x–1.97x to 1.02x–1.09x and Q13
  from 1.50x–1.95x to 1.05x–1.08x. A join's filter that reaches a scan through another join, as
  the filter of Q7's join to its customers reaches `orders` through the join to `lineitem`, keeps
  its row filter, and so does a scan that keeps one for any other reason.
- `COUNT(t.*)` counts the rows `t` is present in, as in DuckDB (#421): a row of `t` whose every
  column is NULL counts, and a row an outer join NULL-extends `t` in does not. DataFusion read it
  as `COUNT(*)`. Over the NULL-extended side of a `LEFT` or `RIGHT` join it counts a column the
  join's condition rejects NULL in; where there is none (a `FULL` join, `ON true`, `IS NOT
  DISTINCT FROM`) it is refused by name.
- `f(x) EXPORT_STATE` is refused by name (#421); sqlparser read the keyword as an alias, and the
  aggregate's value was answered where DuckDB answers its state. `count`, `min`, `max`,
  `bool_and`, `bool_or` and an unordered `list`, whose state is the value, still answer; over
  DISTINCT it is DuckDB's binder error.
- `regr_slope` over no spread in `x` is NaN, and `regr_r2` is 1 over no spread in `y` and the
  square of `corr` otherwise, as in DuckDB (#421); DataFusion answered NULL, NULL and, where a
  spread overflowed, NaN.
- `DISTINCT ON (k) ... ORDER BY o` keeps each key's first row by `o` when `o` does not start with
  `k`, which DataFusion refused (#421). A position as a `DISTINCT ON` key is the select item there.
- What DuckDB's binder refuses is an error (#421): `count` of several arguments, `COUNT(DISTINCT
  *)`, a boolean or NULL as a query's `ORDER BY` key, a literal other than a position as a
  `DISTINCT ON` key, and, in a `GROUP BY ALL`, a window that takes a column itself.
  `string_agg(x, NULL)` is NULL, and `avg(x := v)` and `sum(arg := v)` take DuckDB's parameter
  names. In DuckDB's sqllogictest suite, `test/sql/aggregate` has 882 pass, 914 refused, 1 wrong
  and 74 error, where it had 827, 694, 43 and 307; the whole suite 12690 pass and 411 wrong,
  where 12625 and 459.

A receipt still verifies only on the release that made it. `corpus/receipts` and `demo/receipt.json`
are regenerated for 0.5.1: every receipt's engine string and digest change; every statement, input
and answer is unchanged.

## 0.5.0 - 2026-11-27

Prebuilt `burrmill` binaries for five targets, as a GitHub Release. What changed since 0.4.0:

A receipt still verifies only on the release that made it. `corpus/receipts` and `demo/receipt.json`
are regenerated for 0.5.0; every statement, input and answer is unchanged.

Engine (`burrmill`, feature `datafusion`)

- A Parquet scan that reads only its predicate's columns leaves a hash join's dynamic filter to
  the join rather than evaluating it in the reader (#433). TPC-H Q4's `lineitem` scan reads
  `l_orderkey`, `l_commitdate` and `l_receiptdate`, all of them in its predicate, and in the
  reader took 2.54 s of CPU at SF10 against 0.87 s read whole. Q4 at SF10 went from 408–514 ms to
  242–329 ms, from 3.07x–3.19x DuckDB 2.0.1 to 1.76x–2.08x, and Q22, whose `orders` scan is the
  other plan that changes, from 3.15x–3.27x to 1.56x–1.70x. A scan that reads a column its
  predicate does not, or holds a top-k's filter, keeps its row filter.
- Decimal `+`, `-` and `*` run in plain 128-bit arithmetic where a batch's magnitudes show no row
  can overflow, and `sum` and `avg` over integers and decimals add from the column's buffer, not
  row by row (#433). Arrow's checked kernel made a checked 128-bit multiply per row, and two more to
  rescale an operand. A batch that could overflow, or whose result exceeds its precision, goes to
  that kernel as before, so the same statements are refused. TPC-H Q1 at SF10 went from
  1,065–1,165 ms to 629–677 ms, from 3.37x–3.53x DuckDB 2.0.1 to 1.91x–2.10x. Only the kernels
  change, not the plans.
- A table equated with a filtered dimension's key only through another table reads only the keys
  that dimension keeps (#433). TPC-H Q5 equates `c_nationkey` with `s_nationkey` in a join on two
  columns, whose dynamic filter cannot be split between its probe's scans, so the five nations of
  `ASIA` never reached `customer` and its joins carried 2.28M orders and 9.10M `lineitem` rows at
  SF10, where DuckDB carries 456.8K and 1.83M. `customer` now gets a semi join on the nations the
  region keeps. A dimension reading more than a sixteenth of the table, a volatile filter, and a
  table already joined to the dimension itself are left alone; in TPC-H only Q5's plan changes.
- An inner join whose filtered build side is guessed at a quarter or less of an unfiltered probe
  side is collected rather than partitioned (#433), so the dynamic filter the probe's scan
  evaluates on every row is one hash lookup and not a `CASE` over each row's repartition hash. In
  Q5 at SF10 that filter's CPU went from 2.77 s to 0.77 s. With both, Q5 at SF10 went from 899–985
  ms to 502–522 ms, from 2.98x–3.33x DuckDB 2.0.1 to 1.69x–1.79x, and at SF1 from 97–128 ms to
  50–57 ms. Q16 takes the collected join too, its parts joined to `partsupp`: 171–180 ms to 128–139
  ms at SF10.
- `<`, `>`, `<=`, `>=` and `BETWEEN` between structs or lists order a NULL inside them after every
  value, as DuckDB does (#423): `{'x': NULL} > {'x': 0}` and `[1, NULL] > [1, 2]` are true, where
  Arrow's comparator put the NULL first and answered false.
- `SELECT *` over a `USING` or `NATURAL` join is the left side's columns, then the right side's
  without the join columns, as in DuckDB (#423). DataFusion kept whichever copy's table name
  sorted first, so `t3 NATURAL JOIN t2` put `t2`'s columns first, and over a `LEFT JOIN` it could
  answer the right side's NULL for a row the left side had. A join column of a `RIGHT JOIN ... USING`
  is the right side's and of a `FULL JOIN` both coalesced, in `*` and when named without a table.
  A `NATURAL JOIN` whose sides share no column is DuckDB's binder error, where it was a cross join.
- `POSITIONAL JOIN` is refused by name (#423); sqlparser read `POSITIONAL` as an alias and the
  `JOIN` as a cross join. `JOIN BY (TYPE ...)` and `NEAREST ... BY` are refused by name too, not as
  syntax errors. In DuckDB's sqllogictest suite, `test/sql/join` has 1177 pass, 304 refused, 1
  wrong and 120 error, where it had 1169, 176, 11 and 246; the whole suite 12227 pass and 604
  wrong, where 12199 and 634.
- The sqllogictest harness judges a statement under `SharedDefsExec` by the statement's own sort,
  where it took the shared subqueries for a join's inputs and the plan for unordered (#423).
- INTERVALs are read, written and compared as DuckDB does (#419). Text is DuckDB's
  `Interval::FromCString`: `'47.210'` is 47.21 seconds, where Arrow read 3 years 11 months 6 days,
  and a fraction of a week or a month spills into days as DuckDB spills it. `INTERVAL '1.5' HOUR`
  is an hour, as DuckDB takes the whole part of a unit above a millisecond, and `INTERVAL 3
  decades` is 30 years, where sqlparser read the plural as an alias and the interval as 3
  seconds. An interval cast to text is `2 years`, not `24 mons`. Comparisons normalize, a month
  being 30 days and a day 24 hours, so `INTERVAL 30 DAY = INTERVAL 1 MONTH`. `TIMESTAMP -
  TIMESTAMP` is an INTERVAL of days and time, not a DURATION. An interval whose time passes
  2562047 hours, which Arrow's nanoseconds cannot hold, is refused by name.
- Text cast to DATE, TIME and TIMESTAMP is read as DuckDB reads it, and a DATE or TIME cast to
  text written as DuckDB writes it (#419): ` (BC)`, `/` between the fields, years from 5877642 BC
  to 5881580, `11:` as 11:00 and `24:00:00` as a time, `23:59:60` and a bare `11` refused, and a
  TIME's fraction without its trailing zeros. A DATE's trailing text must be the rest of a
  timestamp, as in DuckDB 2.0.1. DuckDB's `infinity` has no value in Arrow's DATE or TIMESTAMP and
  is refused by name, a `TRY_CAST` too. A date past DuckDB's range from `DATE + n` is DuckDB's
  error, and `date_diff` over a date past what microseconds hold is refused, where it was NULL.
- Text cast to BLOB reads `\xAA` as a byte and a BLOB cast to text writes one back, as DuckDB's
  casts do; a number, or a list of numbers, has no cast to BLOB, as in DuckDB (#419). `BLOB` is a
  type name.
- `x op ANY(list)`, `x op ALL(list)` and `list_contains` answer with DuckDB's NULLs (#419): `4 =
  ANY([1, 2, 3, NULL])` is NULL and `1 = ANY(NULL)` false, where DataFusion answered false and
  NULL.
- What DuckDB's binder refuses is an error (#419): `FLOAT(0)` and `FLOAT(54)`, `DECIMAL(0)`,
  `INTEGER(n)`, a struct naming a field twice, `UNNEST(UNNEST(...))`, `GROUP BY
  ALL` over an UNNEST, an UNNEST of a struct in `GROUP BY`, and `MAP` of two scalars. `FLOAT(25)`
  to `FLOAT(53)` is DOUBLE, and a float cast to BIGNUM rounds half to even, as to HUGEINT.
- The sqllogictest harness quotes a BLOB inside a LIST, STRUCT or MAP as DuckDB's cast to text
  does, and writes dates past chrono's year 262143 (#419). In DuckDB's sqllogictest suite,
  `test/sql/types` has 2727 pass, 1427 refused, 50 wrong and 790 error, where it had 2454, 1421,
  166 and 922; the whole suite 12624 pass and 460 wrong, where 12245 and 583.

- A hash join builds on the side its filter plainly cuts below the other, where it built on the
  side that reads fewer bytes (#433). Statistics being off, a filter's share is guessed from its
  predicate, a tenth for an equality and a third for a range or a comparison of two columns, and
  decides only when it leaves one side under an eighth of the other; a join it decides that way is
  also collected, if inner. TPC-H Q12 at SF10 built its table on all 15M orders, 930 MB, and now on
  the 310.8K `lineitem` rows it keeps, 15.6 MB, and no other TPC-H plan changes.
- A semi join whose build side is guessed, as above, to keep at most an eighth of what its probe
  side reads is collected rather than partitioned (#433), so the dynamic filter it puts in the
  probe's scan is one hash lookup and not a `CASE` over each row's repartition hash. TPC-H Q4 at
  SF10 builds on 573.7K orders and probes 60M `lineitem` rows; that filter's CPU went from 1.77 s to
  0.39 s and Q4 from 493–635 ms to 418–425 ms. Q2 and Q20 take it too, and no other TPC-H plan
  changes.
- A `UNION ALL` answers its first arm's rows, then the second's, as DuckDB does, where nothing
  above it reorders: `SELECT 1 UNION ALL SELECT * FROM range(2, 100) UNION ALL SELECT 999 LIMIT 5`
  answered `1, 999, 2, 3, 4`, as the coalesce above the union passed on whichever arm's batch came
  first (#430). Such a union is now an `OrderedUnionExec`, which still starts every arm at once and
  reads them in turn; an arm of several partitions is coalesced as before. Under an aggregate, a
  join or a sort the plan does not change, and TPC-H's plans are the same. Of the sqllogictest
  suite's records, 12199 pass where 12168 did and 634 are wrong where 665 were.
- A Parquet scan evaluates its `WHERE` in the `FilterExec` above it, not in the reader's row
  filter, where the predicate holds no join or top-k filter and no equality with a literal and the
  scan reads no text or nested column besides the predicate's (#433). The reader evaluated each
  conjunct in a pass of its own and saved no decoding when the rows it kept were scattered. TPC-H
  Q6's `lineitem` scan at SF10 took 3.27 s of CPU that way, against 1.84 s read whole and filtered
  above, and Q6 went from 404–442 ms to 268–296 ms. The predicate still prunes row groups and pages.
  Scans in Q7, 9, 12, 15, 16, 19, 20, 21 and 22 take it too.
- A `HAVING` that compares each group's `sum` with an uncorrelated subquery summing the same rows
  with no groups, as TPC-H Q11 does, now sums the groups for that total, and the groups are computed
  once and read by both (#433). Q11's subquery joined `partsupp`, `supplier` and `nation` again, so
  `partsupp` was scanned twice; at SF10 Q11 went from 189–208 ms to 101–120 ms. Only exact sums are
  taken apart this way, so the total is the same; a sum of doubles, a subquery over other rows,
  grouping sets, and anything correlated or volatile are left alone. No other TPC-H plan changes.
- A semi join on an aggregate's groups, `IN (SELECT k FROM t GROUP BY k HAVING ...)`, over an
  inner join to `t` on `k` whose aggregate above only sums `t`'s columns as the groups do, as TPC-H
  Q18 does, now joins the groups the `HAVING` keeps and sums their sums, so `t` is scanned and
  aggregated once (#433). A `HAVING` is guessed to keep a tenth of its input as groups, so that join
  builds on the groups and is collected. Q18 at SF10 went from 1,398–1,643 ms to 884–1,121 ms. Only
  exact sums are taken apart; a count, a sum of the other side's columns or of doubles, and anything
  correlated or volatile are left alone. No other TPC-H plan changes.
- A correlated `LATERAL` over an aggregate with an empty grouping set (`GROUPING SETS ((), ...)`,
  `ROLLUP`, `CUBE`) gives every outer row a row per empty set, as DuckDB does, even where the
  subquery keeps none of its rows: `count(*)` is 0 there and `sum` NULL (#422). DataFusion joined
  the subquery as if grouped by the correlated column, so such an outer row had no rows at all.
  An ungrouped `LATERAL` with a `HAVING` now filters on those values too: `HAVING count(*) > 0`
  answered a NULL row for an unmatched outer row. `GROUP BY GROUPING SETS (())` is planned as no
  `GROUP BY`, one row even over no input. Any other correlated subquery over an empty grouping set,
  a scalar one among them, is refused by name. Of DuckDB's `test/sql/subquery`, no record is
  wrong where 21 were.
- An inner join whose build side is filtered and guessed, as above, to keep at most a 64th of what
  its probe side keeps is collected rather than partitioned (#433), so the dynamic filter it puts
  in the probe's scan is one hash lookup and not a `CASE` over each row's repartition hash. TPC-H
  Q8 at SF10 builds on 13.45K parts and probes 60M `lineitem` rows; that filter's CPU went from
  4.29 s to 0.81 s and Q8 from 1,013–1,099 ms to 717–750 ms, and at SF1 from 114–123 ms to 78–82
  ms. Q2, 5, 7, 9, 11, 17, 20 and 21 take it too, most for a join on one nation or region; Q17 at
  SF10 went from 808–890 ms to 466–489 ms and Q9 from 1,680–1,855 ms to 1,416–1,569 ms.

Build and CI

- The `burrmill` job frees runner disk before it builds. A Cargo.lock change misses most of the
  build cache, and the full debug build then failed with "No space left on device".

Dependencies

- Every DataFusion crate is 55.3.0, where it was 55.2.0, for branch-55's fixes to LEAD/LAG IGNORE
  NULLS, outer joins with deferred filters, NULL-padded rows in sort-merge join filters and integer
  interval propagation (#452). Both vendored copies are rebased on it; upstream's sources for those
  two crates are the same in both releases, so each change carries over as it was. `arrow` and
  `parquet` do not move. A receipt names the DataFusion it was made on, so one made on 0.4.0 does
  not verify on this revision; `demo/receipt.json` is regenerated, its answer unchanged, and every
  answer in `corpus/receipts` is unchanged. Every sqllogictest record keeps its class.
- Dependabot no longer opens DataFusion bumps; they move by hand, all crates at once, as
  `vendor/README.md` describes (#452).

## 0.4.0 - 2026-11-25

Prebuilt `burrmill` binaries for five targets, as a GitHub Release. What changed since 0.3.0:

A receipt still verifies only on the release that made it. `corpus/receipts` and `demo/receipt.json`
are regenerated for 0.4.0; every statement, input and answer is unchanged.

Engine (`burrmill`, feature `datafusion`)

- Answers as DuckDB 2.0.1 does where DuckDB's sqllogictest suite found small differences (#430):
  `//` and `%` over integers, HUGEINT and DECIMAL raise `Division by zero` where they were NULL,
  except under `CASE`, `AND`, `OR`, `COALESCE`, `TRY` or a window function's arguments, which
  DuckDB evaluates lazily and DataFusion does not, where they stay NULL; beside a float they are
  NULL as before. `list_distinct` drops NULL; a list `||` a NULL is NULL; `array_to_string` with a
  NULL separator joins with `,`; `corr` over pairs with no spread is NaN, one pair included. A bare
  `DECIMAL` or `NUMERIC` is DECIMAL(18,3), within a list, struct or map too, as DuckDB's type names
  there are now renamed as they are at the top. `typeof` names TIMESTAMP_S, TIMESTAMP_MS,
  INTERVAL, STRUCT and MAP as DuckDB does. A NATURAL JOIN on columns named alike but for case is
  refused, where it answered with both columns. Of the suite's 79719 records, 12168 pass where
  12088 did and 665 are wrong where 718 were; `docs/bench/sqllogictest-baseline.tsv` holds the new
  counts.
- An aggregate joined on one of its group keys computes only the groups the join can keep, where
  every row on the other side has a key a filtered scan holds: its input becomes a semi join on
  that scan's keys (`JoinedGroups`, #433). Decorrelating TPC-H Q17's subquery averaged all 2M
  parts over 60M rows at SF10 to keep 2,040. Where the keys read at most a sixteenth of what the
  semi join filters, it is collected, so the dynamic filter on the scan it probes is not a `CASE`
  over each row's repartition hash. Q17 at SF10 went from 1,469 to 1,553 ms to 756 to 838 against
  DuckDB 2.0.1's 276 to 296, and at SF1 from 141 to 147 to 113 to 118. Q2 and Q20 also take the
  semi join; every TPC-H answer is still DuckDB's.
- Under a budget with a spill directory, a hash join whose build side's files hold more than half
  the statement pool, or cannot be measured, is planned as a sort-merge join, whose sorts and key
  buffer can spill where a hash join's build side cannot. TPC-H Q21, refused at SF10 under 2 GiB,
  answers at SF10, SF30 and SF100 with a spill directory, and as DuckDB does (#383). A join that
  fits keeps its hash join, and so does one that builds on an aggregate's groups, which the files
  do not measure, as TPC-H Q18's `IN` does. Without a spill directory no plan changes and Q21 is
  refused as before.
- A spilling budget's spillers leave a sixteenth of the pool free for consumers that cannot spill,
  such as a sort's merge, and a repartition spills past its fair share rather than borrowing; both
  had starved Q21 at SF30 (#383).
- A sort that holds nothing, starting or just spilled, may take its batch from that reserve, within
  its fair share. It has nothing to spill, so refused it refused the statement, `Not enough memory
  to continue external sort`: what spilling sorts gave back was lent again to the ones borrowing,
  whose loans leave one fair share free for every consumer under its share, 18 MB in all with
  Q21's 96 spillers. Q21 at SF30 under 2 GiB was refused once in at least 14 runs, and its `EXPLAIN
  ANALYZE` at SF100 once; at 16 threads at SF30 it was refused in each of 4 processes, and now
  answers 15 of 15 (#434).
- JSON and NDJSON are read as CSV is since #407: on the budget's threads, a batch every 4 MiB of
  text, never held as rows before the columns are typed, and the 1 GiB cap on a JSON file is gone.
  Objects one after another are cut at record starts; a JSON array is cut the same way, at the
  `{` after a `,`, and where a guess at a cut lands inside a record that chunk is read again from
  where the one before it ended. Types, notes and refusals are the tab's: one inference path over
  the whole file, so a value far into it that its key's type does not read is refused at its row
  and key. Text that does not parse is still refused at its line and column, found by one walk
  over the file. The table, the receipt (`json:<sha256>:<bytes>`, unchanged) and every refusal are
  the same at any thread count. The 1 GB file of `burrmill-bench json-ingest` reads at the CLI's
  default `--memory` of 4 GiB, in 1.43 s at 8 threads with a peak of 1.43 GiB, where it peaked at
  3.32 GiB before (docs/bench/json-ingest.md) (#413).
- TPC-H Q17 at SF10 is within 1.5x datafusion-cli at 8 threads (0.98x to 1.30x over five rounds),
  with its answer DuckDB's. No code changed since #399 fixed the cause, which
  `docs/bench/tpch.md` now names (#381).
- TPC-H Q2 at SF10 is within 1.5x datafusion-cli at 8 threads once the load allows: 1.31x to 1.39x
  over five rounds at a 1-minute load of 7.6 to 8.8, and 1.45x to 1.73x at 11 to 15. Its answer is
  DuckDB 2.0.1's, and no aggregate in its plan is ordered. No code changed: #399's
  `LiteralGroupKeys` fixed it with Q17 (#382).

CLI (`burrmill`)

- `burrmill` with no command, or `burrmill PATH...`, is a shell: a prompt with history, statements
  over several lines that run once one ends with `;`, and `.tables`, `.schema [TABLE]` (both from
  `information_schema`), `.timer on|off`, `.mode table|csv|json`, `.read FILE`, `.help` and
  `.quit`. The banner and the prompt name the session's trust (a sandbox, the only kind until #387)
  and its budget. Ctrl-C cancels the statement running through the engine's token and returns to the
  prompt; Ctrl-D leaves. With stdin not a terminal it runs stdin's statements with no prompt and
  exits 1 if any failed. Line editing is rustyline, pure Rust; the wasm build does not reach it.
  `burrmill` alone used to print the usage and exit 2; `burrmill --help` still does. `q` and
  `verify` are unchanged (#390).

Bench (`burrmill-bench`)

- `DUCKDB=<path to the duckdb CLI>` makes `tpch` and `csv-ingest` compare against that CLI rather
  than the bundled DuckDB (which reports v1.5.4): its answers come back through a Parquet file it
  writes, its times from its `.timer`, its peak RSS from `wait4`, and the version it reports is
  printed. `docs/bench/tpch.md`, `docs/bench/csv-ingest.md` and the README's TPC-H and CSV figures
  are re-measured against DuckDB 2.0.1 on CPU, with Burrmill and datafusion-cli in the same window;
  the README says what Sirius is and that no Sirius numbers were measured (#414).

Build and CI

- DuckDB's own sqllogictest suite, every `test/sql/**/*.test` at v2.0.1, fetched as data and never
  committed, runs against the engine in a CI job of its own (`yatr sqllogictest`, run by
  `docs/bench/sqllogictest.sh`). Each record is a pass, a refusal by name, a wrong answer, an error
  or a skip, judged as DuckDB's runner judges it. `docs/bench/sqllogictest.md` publishes the counts
  per directory: 12088 pass, 6828 refused, 718 wrong, 3594 error and 56491 skipped of 79719
  records. The job fails if any directory's wrong answers rise or its passes fall against
  `docs/bench/sqllogictest-baseline.tsv`, and says how to lock in an improvement (#386). The
  harness is an example behind a feature of its own, `sqllogictest`, which adds nothing to the
  library and keeps it out of `cargo test --features datafusion`.

## 0.3.0 - 2026-11-24

Prebuilt `burrmill` binaries for five targets, as a GitHub Release. What changed since 0.2.0:

A receipt still verifies only on the release that made it. `corpus/receipts` and `demo/receipt.json`
are regenerated for 0.3.0; every statement, input and answer is unchanged.

Engine (`burrmill`, feature `datafusion`)

- `EngineBuilder::csv(path, table)` and `json(path, table)` open a CSV, JSON or NDJSON file as a
  table through `burrmill-ingest`, the tab's reader, so a column is typed as the tab types it. The
  table is held in memory, and that memory comes out of the budget's; a file that would need more
  than is left, or is JSON over 1 GiB, is refused. A short row, a quote never closed or a cell its
  column's type does not read is refused at its row and column. A receipt names such a file
  `csv:<sha256>:<bytes>` or `json:<sha256>:<bytes>`, by its bytes, as it names a Parquet file; no
  existing receipt changes (#389).
- A CSV is read on the budget's threads and built as a batch every 4 MiB of text, not held as rows
  before its columns are typed, and the 1 GiB cap on a CSV file is gone. Each column's type is still
  chosen over the whole file, so a cell far into it that its column's type does not read is refused
  at its row and column. The table, the receipt and every refusal are the same at any thread count.
  The 1 GB file of `burrmill-bench csv-ingest` now reads at the CLI's default `--memory` of 4 GiB
  (#407).

CLI (`burrmill`)

- `burrmill q` and `verify` read a `.csv` file as CSV and a `.json`, `.ndjson` or `.jsonl` file as
  JSON, named as a Parquet file is, `NAME=PATH` included. Directories are read for Parquet only, as
  before (#389).

Ingest (`burrmill-ingest`)

- JSON that does not parse is `IngestError::Syntax`, with the line and column it went wrong at,
  where it was `Invalid` (#389).
- An unclosed quote's issue names the column it opened in (#389).
- `ingest_parallel` reads CSV on up to a given number of threads, with the same table, report and
  refusals as `ingest_bytes`, which is that reader on one thread. A CSV table is now a batch every
  4 MiB of text rather than one batch, and the tab and the engine type it by the same pass (#407).

Dependencies

- `parquet` and the `arrow` 59 crates are 59.3.3, for RUSTSEC-2026-0595, an unsoundness
  advisory against `parquet` 59.3.2 (#409).

## 0.2.0 - 2026-11-22

Prebuilt `burrmill` binaries for five targets, as a GitHub Release. What changed since 0.1.0:

A receipt still verifies only on the release that made it. `corpus/receipts` and `demo/receipt.json`
are regenerated for 0.2.0; every statement, input and answer is unchanged.

Engine (`burrmill`, feature `datafusion`)

- TPC-H Q17 was quadratic in its parts through a constant group key; literal keys are taken out of
  the aggregate so that group is not ordered. Q2's correlated `min` is the same shape and fell with
  it. At SF10, Q17 went from 25.6 s to 1.7 s (#399, #381).
- `now()` is each statement's own, not the moment the engine opened, and a plan that calls a
  function that is not immutable is not kept (#372).
- Small statements (scans under 4 MiB) plan in one partition, on the statement's own thread, with
  the plan kept for the same text (#370); they get one optimizer pass, and analyzer rules skip
  expressions they cannot rewrite (#371, #376, #403). Finished statement threads are kept for the
  next statement (#396). Small local file ranges are read on the calling thread (#379).
  `datafusion-expr` is vendored so an expression is named once (#378).
- Analyzer rules before sharing walk each shared subtree once (#367).
- A sort key nesting `abs` or `sqrt` satisfies the order it was sorted by (#368).
- Every in-memory scan now sees the statement's deadline as it reads, and the relation bound is 96,
  after the untrusted-SQL sandbox found both holes (#369).
- The `url` crate is past RUSTSEC-2026-0592 (#398).

Tools and packaging

- A `v*` tag on main builds `burrmill` for five targets (static musl on both Linux architectures,
  both macOS architectures, and Windows), smokes each binary, writes `SHA256SUMS` and publishes the
  GitHub Release. A push to `release-dry-run` does the same and publishes nothing (#397, #391,
  #400, #401).
- The untrusted-SQL sandbox's threat model and a refused corpus of 106 attempts (#369).
- TPC-H at SF10: Burrmill's own costs against datafusion-cli measured, no default changed
  (#402, #384).


## 0.1.0 - 2026-11-19

The first release on crates.io, with `burrmill-parquet-source` 55.2.0. What changed since 0.0.1:

Engine (`burrmill`, feature `datafusion`)

- Any Parquet file, directory or store prefix opens as a table, with hive partitions (#352).
- Strict decimals: exact at the declared scale or refused, with `div(a, b, scale, mode)` (#353);
  `DECIMAL` up to 76 digits, strict mode included (#359).
- Deterministic mode answers the same bytes at any thread count and segment layout (#354).
- Query receipts: a re-checkable hash of statement, settings, inputs and answer (#355). A receipt
  verifies on the release that made it; `corpus/receipts` is regenerated for 0.1.0, with every
  statement, input and answer unchanged.
- `ASOF [LEFT] JOIN ... ON` and `USING`, at DuckDB's answers (#357).
- A join under an aggregate stops within 100 ms of its deadline, now tested (#365).
- A spilling budget's pool is shared fairly, a spilled repartition batch gets its own file, and
  a fold is left to DataFusion's aggregate when the budget can spill (#285, #330).
- A metered statement is costed from kept row-group statistics and column sizes, not footers
  (#317); a scan's bookkeeping is charged to the pool, and its parquet metrics are one set per
  partition (#313, #325).
- A held definition's built values are charged once (#316). A `HAVING` with no aggregate answers,
  and a panic below `Engine::sql` is an internal error (#328).
- `inspect` exports the functions a statement calls (#321); every statement path parses with the
  engine's dialect (#319).

The tab (`burrmill-wasm`, `demo/`)

- Aggregates and pseudonymised modes leak less: counts as order-of-magnitude buckets, failures by
  variant only, pseudonyms dealt afresh per ask and never applied to a literal (#282, #314, #315,
  #324). SQL runs with no model at all (#335).

Tools and packaging

- `burrmill`, the CLI, for strict, deterministic and receipted queries over Parquet (#356), static
  on x86_64 musl (#363).
- The Parquet source is its own crate, `burrmill-parquet-source`, so no consumer needs a
  `[patch]`; the README states the semver and MSRV policy (#364).
- TPC-H at SF1 and SF10 against DuckDB and datafusion-cli, losses first (#358).
- yatr runs every task (#331-#337).

## 0.0.1 - 2026-11-11

The first tag, on main as it stands. What the pull requests since #95 changed, #277 the last:

Engine (`burrmill`, feature `datafusion`)

- A batch over 4 MiB is handed to the caller alone, so nothing is built behind it (#273).
- A spill past its disk cap is `LimitExceeded` (#272).
- A statement reads at most 128 relations (#271).
- Rules over shared definitions move the plans they walk (#274).
- Local segments' footers are cached once for the process (#267), a table bound again to the same
  files reuses its file list (#268), and a scan holds pool memory for the segments it has
  opened (#269). RFC-0047 says what a process keeps (#270).
- A statement still planning stops when cancelled; SQL is capped at 1 MiB and error text at
  4 KiB (#252).
- Cancelling one statement stops that statement, and a statement can have a deadline (#239).
- An overflow or a budget refusal is its own error, `Overflow` or `LimitExceeded`, and
  `BurrmillError` is non-exhaustive (#230).
- `Engine::builder()` opens an engine from any source, budget and shared pool (#222).
- A statement can take `$n` placeholders (#233).
- A host can refuse EXPLAIN, which names segment paths (#246).
- A cast to TIMESTAMP is microseconds (#250).
- `list_sum`, `list_min` and `list_max` answer as DuckDB's (#248).
- A refused DuckDB form names what to write instead, and `docs/sql.md` lists what is
  admitted (#232).
- An address decodes only from lower-case hex (#219), and `register_facts` says what declaring
  one promises (#259).
- A hot tip folds only the credit and debit shape, and a cold row without a block is
  refused (#216).
- A shared subquery's readers hold a bounded number of its rows (#228).
- DataFusion 55.2 (#249); hashbrown 0.17 (#231).
- A statement always runs on its own thread, and one its caller stops still reports what it read (#207).
- Only a decode the rewrite placed can turn addresses off (#205).
- A hidden registration name is refused whatever comes before it (#204).
- `levenshtein` refuses past a bounded amount of work, and a cancel frees the gate (#198).
- List comprehensions are found in one pass (#197); a multi-byte character after a bracket no
  longer panics that rewrite (#119).
- Wide nests read footer schemas once per process and canonicalise directories once (#127).
- A union's top-k sorts by its merge's whole order (#126).
- `Engine::result_schema` is public (#124).
- Statement and scan-planning threads get the planner's 8 MiB stack (#123).
- The memory a statement's computed values hold is bounded and charged to the pool (#122, #125).
- A metered statement reports what it selected, read and held (#120), and times its segment scans
  on the thread CPU clock (#121).
- Addresses are fixed binary between the scan and the answer (#116), through recursive queries,
  correlated subqueries and pushed filters (#118); a column holding something else turns that
  off (#117), and `lower()` on one reaches the scan as the column itself (#108).
- A shared subquery too big to hold runs a fresh plan for each reader (#113); a shared definition
  is cut to what its readers take (#102); a repeated window is computed once (#103).
- A budgeted session reads 2,048 rows at a time (#112).
- Running max and min over a growing frame are one pass per partition (#107), and plan under one
  target partition (#111).
- RFC-0046: what sealed history has already answered is kept (#104).
- A symlinked segment is sized by its target (#105); `SegmentTable` reads the session's footer
  cache (#101).
- A view's or derived table's ORDER BY orders the answer when nothing above reorders (#95).
- Runs in a browser tab: an async query path with no tokio spawn on wasm32 (#106, #109).

Ingest and the tab (`burrmill-ingest`, `burrmill-wasm`, `demo/`)

- Ingest opens Parquet (#257) and JSON (#262) under the same budgets as CSV. A Parquet page
  claiming more than the budget (#261) and a list or map column (#266) are refused first.
- A first row is taken as names only when the rows under it are not all text (#238).
- A decimal with a negative scale prints with its zeros appended (#234).
- Aggregates mode returns the statement's own groups and still counts every small one (#221).
- Pseudonymised mode finds a tokenised value by rolling hash (#218) and deals token numbers at
  random (#256).
- In schema mode only a statement that does not plan goes back to the model (#240).
- The demo page passes an axe run (#241), fits a 360 px screen, exports CSV and runs edited
  SQL (#255), and requires Trusted Types, caches only its shell and budgets aggregate
  asks (#260).
- The tab is described in `docs/browser.md` (#235).
- Untrusted CSV becomes Arrow in a browser tab, and the demo page asks a model about it in four
  privacy modes (#128).
- Values are no longer changed silently: decimal marks per column, real dates, offsets, leading
  zeros (#195).
- The memory budget counts empty fields, rows and the built columns (#196).
- A sniff window that splits a character still reads as UTF-8, and delimiter sniffing is
  linear (#208).

Build and CI

- A nightly job fuzzes each target for ten minutes, SQL among them (#251, #258, #263, #264).
- CI runs every demo browser test against the built engine (#242, #277) and keeps the wasm32
  build free of warnings (#265).
- Every crate sets `publish = false` (#229). Dependabot leaves what moves with DataFusion, and
  the DuckDB oracle, alone (#217, #237, #247).
- The README's QoS and allocations figures are re-measured (#276), and the docs describe the
  tree as it stands (#220).
- Arrow 59.3.2; zstd and tokio move past their advisories (#202).
- CI checks dependencies with cargo deny, runs read-only, and pins the toolchain (#206).
- CI tests `burrmill-wasm` and gates the tab's engine at 8 MiB gzipped (#192).
- The bench allocates as nuthatch does (#114); where the time goes is measured (#115).
- The organisation is `nuthatch-org` (#96).
