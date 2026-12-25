# The browser tab

What the demo page and `burrmill-wasm` do today, read from the code. A CSV, JSON or Parquet file
is read and queried inside the tab; a model is asked for SQL, and only what is listed below goes to
it. The page does the HTTP (`demo/app.js`); the crates do none.

## Pieces

- `crates/burrmill-ingest`: untrusted CSV, Parquet with its `parquet` feature and JSON with `json`,
  to Arrow under a budget. It does not depend on the engine. JSON is an array of objects or objects
  one after another; a key is a column name, so it is part of the schema and leaves with it, and a
  nested value stays in its cell as text. A Parquet `FLOAT` or `DOUBLE` column keeps that type; no
  number in CSV or JSON is read as one. A Parquet file with a list or map column is refused, since
  nothing in the file bounds what one decodes to; a struct of plain fields is read as text.
- `crates/burrmill-wasm`: the JS package. Ingest, the engine (`Engine::open_empty_within`, one table
  `t`), the card, the checks on each mode's feedback and on the model's answer (`src/session.rs`,
  `src/aggregates.rs`, `src/pseudonym.rs`, `src/redact.rs`, `src/model.rs`, `src/chart.rs`).
- `crates/burrmill-size`: links ingest with the operator or the engine so the wasm gzip can be
  measured (`docs/bench/ingest-wasm.sh`, `docs/bench/engine-wasm.sh`). Not a JS API.
- `demo/`: the page (`index.html`, `app.js`), the worker that holds the session (`worker.js`), the
  offline shell (`sw.js`), and the browser tests (`*.mjs`).

The engine compares integers with `simd128` (`df/compare.rs`), so the browser needs WebAssembly
SIMD: Chrome 91, Firefox 89, Safari 16.4 or later.

## What leaves in every mode

Each request to the model (`promptText` and `requestBody` in `demo/app.js`) carries:

- the card (`Session::card`): table name, row count (in aggregates mode a bucket, as below), CSV dialect (`parquet` or `json` for those
  files), each column's name, inferred type, null count and note, and ingest issues as row number,
  column and reason. No cell value.
  For a column the user ticks as a sign, one word for its sign; for one ticked as a date, its
  minimum and maximum;
- the grammar (`Session::grammar`): the dialect (DuckDB), the admitted statement kinds, the DuckDB spellings the engine rewrites (`Engine::duckdb_spellings`), the few it refuses by name, the functions refused over DECIMAL, and the registered function names;
- the question, and on a retry the model's own previous statement with that attempt's feedback.

A query that failed before reading a row sends its message through `redact`, which replaces stored
cell strings and quoted spans of four characters or more. Whether a failure while reading rows, or
an answer with no rows, is sent depends on the mode below. A failure that is sent is a fixed kind
taken from the error's variant, never from its text (`overflow`, `too_big`, `stopped`, `failed`),
from `Session::failure`; an empty answer that is sent is its shape (`feedback_shape`): row count,
column names and types, and whether it was truncated. Every statement is first held to table `t` by `inspect::reach_uploads`.

The answer is run, charted and narrated in the tab (`Session::present_bound`); its rows are not sent.
Its statement can be edited and run again with "Run here", which queries the tab and sends nothing;
the model's narration is dropped, since it was written for the other statement. "Download CSV" saves
the rows on the page, with a `'` before any cell that a spreadsheet would read as a formula.

## The four modes

- **Schema** (the default). Only the above, and a second request only after a failure before any
  row was read (`Failure::before_rows`). A statement that finds no rows, or fails while reading
  them, is shown on the page and nothing more is sent, so whether another request arrives depends
  on the schema alone.
- **Aggregates**, k = 10 (`AGGREGATE_K`). The model's statement is rewritten by `measure_sql`: it
  must be one grouped read of `t`; `HAVING`, `LIMIT` and any `group_n` it wrote are removed, and
  `count(*) AS group_n` is added. Each output must be a grouping key, or `count`, `sum` or `avg` of a
  column with arithmetic, `CAST` and `round` over them; `DISTINCT` only in `count`; `FILTER` and
  `CASE` inside an aggregate are refused, as is a CTE named `t`. A count may stand only as itself
  (cast or rounded) or as what a `sum` or `avg` is divided by: `count(*) * 7` or `count(*) - 45` is
  refused. The feedback (`filter_payload`) is the groups with `group_n` of at least k and the
  number dropped. Anything else sends no group and a reason.
  Every count leaves as a bucket (`bucket`): `0-9` below k, then `10-99`, `100-999` and so on. That
  is each group's `group_n` and each count the model wrote, the number of groups dropped, and the
  card's row count. One member added to or taken from a group changes nothing sent unless the
  count sits exactly on an edge, such as 99 and 100; that is the same bounded leak as comparing two
  asks. An answer with no row and one whose groups were all dropped send the same thing, the
  groups go in one order whatever `ORDER BY` said, and a `HAVING` over a count or a limit after
  `ORDER BY` a count is not applied to what is sent (`not_applied` says so), since either would
  pick groups by an exact count. `sum` and `avg` are sent exact.
  **The limit.** Aggregates mode keeps rows from leaving and coarsens counts, but a model that sets
  out to can learn about a single row from a run of questions: a key or `WHERE` that singles out
  one person still moves an exact `sum`, `sum(flag)` is that group's exact size, and one member
  at the edge of k moves a group between sent and dropped. Do not use it on data whose single rows
  must stay secret. The page says so where the mode is chosen. A statement that fails while reading rows sends only that it failed, with no kind, and
  one `measure_sql` refuses gets its refusal whether it failed or not. Once the groups have been
  sent, a later attempt that fails or finds no rows ends the question on the page. Whether a
  passed statement fails is still one bit per attempt about the data, and can be about one member:
  `error()`, an overflow or a failed cast in a `WHERE` or a key can turn on one value.
- **Pseudonymised**. The user marks identifier columns (`Session::bind`; `Session::proposals` offers
  them). Each distinct marked value is a token such as `CUSTOMER_3`; the map stays in the tab
  (`pseudonym::assign`) and narration restores values locally. A marked column (or a name renamed from one)
  may stand only as a bare output column or a bare `GROUP BY` key: `projection_allows` refuses it
  anywhere else, by name in an expression, `WHERE`, `HAVING`, `QUALIFY`, a join condition,
  `ORDER BY` (also by position or `ALL`) and `DISTINCT ON`, and by a closing scan in any other clause
  (`LIMIT`, a named window). It also refuses a `NATURAL` join, a set operation other than `UNION ALL`
  over a marked column, `* REPLACE`, `* RENAME`, a star alias and a column list on the table
  (`t AS s(a, b)`). If allowed, the statement runs again over a copy of `t` in which each marked
  value is its token (`pseudonym::tokenise`), and those rows go: a token in them came from a marked
  column, and a literal in the statement goes as it was written, whatever it is. An unmarked column
  with a cell that is, contains (eight characters or more) or looks like an identifier is withheld
  (`pseudonym::withheld`): while one is, a statement that names it anywhere, or uses a star, a
  column list or a `USING` or `NATURAL` join, sends no rows. That is decided from the table, not the
  answer, so a literal cannot ask whether it is one of the values. A copy in another spelling, such
  as `user20 at mail` in an unmarked column, is not recognised and goes as it is. Renaming a column clears the
  marks. With nothing marked, no rows are sent. Only a statement `projection_allows` passes is told that it
  failed while reading rows or found no rows (`Session::admits`); a refused one gets its refusal
  either way, and the page asks nothing more about it.
- **Local model**. Every failure and empty answer is sent. Requests go to `http://127.0.0.1:<port>/v1/messages` with no key, and carry
  `SELECT * FROM t` as JSON, up to the row cap. The model field holds a name the local server has
  (it starts empty in this mode), and the server must allow the page's origin: for Ollama, set
  `OLLAMA_ORIGINS`. A server that does not shows as a failed fetch.

## Budgets

- Ingest, `Budget::untrusted` (`crates/burrmill-ingest/src/budget.rs`): 200 MiB of input, 5,000,000
  rows, 1,024 columns, 1 MiB per cell, 512 MiB of memory, a 64 KiB sniff.
- Engine: 256 MiB (`MEMORY_BYTES` in `crates/burrmill-wasm/src/session.rs`), one partition.
- Rows handed to the page from one query: 5,000 (`RESULT_ROWS`).
- The page: a file over 200 MB is refused before it is read (`MAX_FILE_BYTES`); a request asks for
  at most 2,048 tokens; four attempts per question; the outbound log keeps eight requests, each
  shown to 64 KB; aggregates mode takes 20 asks per page load (`AGGREGATE_ASKS`), counted on the
  page, which bounds differencing across asks without preventing it.
- A statement running past 60 s (`QUERY_MS`), or one the user stops with "Stop the query", ends the
  worker; the page starts a new one and opens the held file in it again, so the file and its
  renames survive.
- The gzip of ingest plus the engine for wasm32 must be at most 8 MiB (`tab-wasm` in
  `.github/workflows/ci.yml`).

## What the page enforces

From `demo/index.html` and `demo/app.js`:

- A Content Security Policy: `connect-src` is the page's origin, `https://api.anthropic.com` and
  `http://127.0.0.1:*`; scripts from the origin only, with wasm compilation allowed; no objects, base or form targets;
  Trusted Types required for script sinks. The meta tag carries what a meta tag can; `demo/_headers`
  is the same policy as headers, adding `frame-ancestors 'none'` and covering `worker.js`, for a host
  that reads that file (`headers.mjs` serves it). The page should have an origin of its own, since
  OPFS and Cache Storage are shared across one.
- A Trusted Types policy that refuses HTML and script, and script URLs except same-origin `.wasm`,
  `worker.js` and `sw.js`.
- The service worker answers and caches only the files in its `SHELL` list.
- The first local-model ask adds a second policy holding `connect-src` to the origin and
  `http://127.0.0.1:*`, so the document cannot reach `api.anthropic.com` until it is reloaded, and
  an ask in another mode after it is refused.
- Requests with `redirect: 'error'` and `credentials: 'omit'`.
- The key stays in the tab, and in `sessionStorage` only if "Remember the key in this tab" is ticked.
- "Confirm before sending" is on by default; each request is shown in the log and waits for Send or
  Don't send.
- A 4xx other than 429 stops the question with the API's message. A 429, a 529 or a 5xx waits (`retry-after` if sent, else a doubling pause) and sends the request again without telling the model; if the attempts run out the page shows the API's message.
- The local model's port must be 1 to 65535.
- A column name or question matching an identifier label (email, phone, iban, ssn, patient, hiv,
  id) shows a warning. It does not stop a send.
- A file is stored on the machine (OPFS) only if "Keep this file on this machine" is ticked, and
  only once it opens.

## Tests

- Rust, run by `cargo test -p burrmill-wasm` in CI's `tab-wasm` job: what each mode sends is checked
  against canary values in `src/session.rs`, `src/aggregates.rs` and `src/pseudonym.rs` (for example
  `the_card_has_no_cell_and_a_sign_has_no_magnitude`, `a_member_value_does_not_leave_through_a_large_group`,
  `an_identifier_cannot_choose_rows`, `an_error_while_reading_rows_sends_its_kind_not_its_message`).
- The page: `demo/egress.mjs` drives the page in Chromium with Playwright and fails if a canary cell
  appears in any request body or in the log, if the key is in a body, or if any host other than
  localhost and `api.anthropic.com` is contacted. `aggregates.mjs`, `pseudonym.mjs`, `local.mjs`,
  `send.mjs`, `warn.mjs`, `offline.mjs` and `persist.mjs` cover the other modes and controls,
  `guesses.mjs` asks about one person both ways and fails if the two sent different requests, and
  `a11y.mjs` fails on any axe violation. CI's `demo` job builds the engine with `demo/build.sh` and
  runs every `demo/*.mjs`.

Building on macOS needs Homebrew's LLVM (`brew install llvm`): Apple clang has no wasm32 target, and
`zstd-sys` compiles C. `demo/build.sh` finds it and sets `CC_wasm32_unknown_unknown` and
`AR_wasm32_unknown_unknown`; building `burrmill-wasm` for wasm32 by hand needs the same two set to
`$(brew --prefix llvm)/bin/clang` and `llvm-ar`.
