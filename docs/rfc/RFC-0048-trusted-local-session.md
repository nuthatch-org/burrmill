# RFC-0048: Trusted local sessions

- Status: Draft, 2026-12-13. Answers burrmill#387. Chief accepts or declines this RFC before
  any implementation slice starts.
- Depends on: the [sandbox contract](../sandbox.md), query receipts (#341), and CLI HTTPS
  Parquet input registration (#610).

## §0 What this RFC is for

At their own terminal, a user should be able to query files by name, save an answer, and keep
tables, views and settings for the next statement. SQL in this session runs with the process's
filesystem permissions and can make the HTTPS requests described below. The CLI is for SQL the
operator trusts, including when a script or pipe supplies the statement. A host serving SQL
from someone else continues to use the sandbox.

## §1 Who selects the session

The native CLI selects trusted local mode by default for its shell and one-shot SQL. A
`--sandbox` option selects the existing sandbox SQL behavior for either entry point. The shell
banner and prompt, and the CLI help, show which authority applies. Explicit CLI inputs
(`[NAME=]PATH`, including #610 URLs) and output arguments remain host actions in either mode.

`Engine::builder()` opens a sandbox by default, even in a build containing both modes. A native
embedder can opt in at construction through an explicit builder method gated by a non-default
build feature. Nuthatch and the browser tab build without that capability. The tab's WASM
target also excludes it, and neither host exposes a configuration or request option for it.
The choice is fixed for the engine's lifetime. SQL, including `SET`, has no way to select it.

DuckDB's `enable_external_access` defaults to true. Turning it off disables external access
such as file readers, `COPY` to files, and extension installation and loading.
`allowed_directories` specifies filesystem directory exceptions whose contents remain accessible
with external access disabled. It does not confine a connection with external access enabled.
Burrmill copies the distinction between an externally capable local session and one whose
external access is disabled. The sandbox continues to expose only host-registered inputs and
ships without a SQL directory exception. Trusted mode admits the specific operations in §2
through an explicit list. See [DuckDB's configuration settings][duckdb-config],
[securing DuckDB][duckdb-security], and the [Nuthatch integration notes][nuthatch-duckdb].

## §2 What trusted SQL admits and what it can prove

A statement can use the trusted operations below in addition to the sandbox's query surface.
Relative paths are resolved from the CLI's working directory, fixed at session creation.
The engine still admits one parsed statement at a time and applies statement and resource
limits, reserved-name checks and exact arithmetic. Each new operation must respect the session's
memory budget and any supplied deadline and cancellation token. Extensions, arbitrary commands,
attachments and generic DataFusion DDL or configuration passthrough stay outside this surface.

The existing deterministic query receipt commits to the statement, engine and answer settings,
content identities of inputs and the canonical Arrow answer. This RFC keeps that format.
Receipt requests for a statement or dependency that cannot be represented in it fail before
external I/O or a session change. Ordinary execution may proceed when the caller requests
no receipt.

| Trusted SQL | Admission | Receipt |
| --- | --- | --- |
| `SELECT * FROM 'trades/*.parquet'` | Resolve a literal local path or glob per statement, freeze the sorted match list for that statement, and use the existing Parquet reader. Empty matches fail. | None for direct file reads. The glob's membership and bytes are live inputs. Register the files explicitly through the existing input path to request a deterministic receipt under its existing rules. |
| `SELECT * FROM read_csv('trades.csv')` | Read a literal local CSV path with Burrmill's existing CSV reader and header/type rules. | None for direct reads. A replay would need the exact parsed bytes and reader options. Explicit CSV input registration keeps its current receipt behavior. |
| `COPY (SELECT …) TO 'out.parquet'` | Export a query result as CSV or Parquet using a literal local destination. Stage in the destination directory and publish only on success. Refuse an existing destination, including one created while the export runs. | None. A query receipt covers an answer, while this command creates a file with its own bytes and encoding. The inner query can be run separately under the ordinary receipt rules. |
| `CREATE VIEW name AS SELECT …` | Create a session-local definition, with no silent replacement or shadowing of existing names. Bind it under trusted rules and resolve its inputs again on use. A failed definition leaves the catalogue unchanged. | None for the definition. Queries depending on a SQL-created view also decline receipts because the existing format does not commit to its definition or replay its session setup. |
| `CREATE TABLE name AS SELECT …` | Materialize the query in a session-local, read-only table charged to the session budget. Publish its name only after the full result succeeds, under the same name rules as views. | None for creation. A later deterministic query may receipt the materialized rows as a `rows:` input once the receipt path can hash the stored snapshot. Verification then requires those rows and proves the later answer, with no claim about how the snapshot was made. |
| `SET threads = 4`, `SET strict_decimals = true` | Validate a closed list of typed session settings, starting with threads within the builder's bound and strict decimal mode. Apply the change only to subsequent statements. | None for the setting change. Later queries follow ordinary receipt rules. Strict decimals are already recorded and deterministic receipts must agree across thread counts. |
| `SELECT * FROM 'https://example.org/trades.parquet'` | Read one literal HTTPS Parquet URL with the #610 reader behind binding. Carry the deadline and cancellation into requests. Require byte-range support, keep redirects on HTTPS and refuse credentials in the SQL URL. | None. HEAD metadata, range responses and footer caching do not establish a replayable identity for the whole file. A local captured copy can go through the ordinary input and receipt path. |

`CREATE VIEW`, `CREATE TABLE AS` and `SET` last until the engine closes. `COPY` is the only
admission here that persists a change outside the session. `EXPLAIN` and `EXPLAIN ANALYZE`
cannot confer additional authority or wrap a trusted write or session mutation.

## §3 How the remote item builds on #610

[#610][remote-parquet] already accepts an HTTPS Parquet URL as a CLI table argument. The CLI
registers it before running SQL, which refers to the table by name. That argument path remains
available as it is today. This RFC adds a SQL literal that can initiate the same read from a
trusted session. Share #610's HEAD and Range GET transport, footer handling and refusal for
servers that cannot serve ranges. The SQL entry point accepts HTTPS only and adds a
statement-scoped lifetime and cancellation contract. It does not introduce remote globs, URL
writes, or a network function in the sandbox.

## §4 Slices, smallest first

Each slice is independently reviewable. The first is a prerequisite for the rest. The CLI
default changes with the first useful SQL admission, after mode selection and its gate exist.

1. **Session selection and boundary test.** Done when a feature-enabled build can exercise both
   modes, the default builder still runs the sandbox, and the tab and Nuthatch configurations
   cannot select trusted mode. The full existing sandbox refusal suite, including
   `tests/sandbox_corpus.rs` and the refusal tests linked in the sandbox contract, passes
   unchanged in the same build that contains trusted mode. Keep this gate in every later slice
   and test each newly admitted form in both modes. Rejected forms in sandbox mode must leave
   files, network, catalogue and settings untouched.
2. **Typed `SET` and CLI selection.** Done when the shell and one-shot CLI select trusted mode
   by default, `--sandbox` preserves refusals, and shell tests prove setting validation,
   persistence across statements, isolation between sessions and the receipt behavior in §2.
3. **Local Parquet paths and globs.** Done when a single file and a multi-file glob agree with
   explicit registrations on the same fixtures, and missing matches and receipt requests are
   refused. Tests hold the bound match list fixed through execution.
4. **Local `read_csv`.** Done when direct and registered reads agree on the same fixture,
   malformed input gives the reader's error, and neither sandbox execution nor a receipt
   request attempts a file open.
5. **Session views.** Done when a view over a trusted reader can be used in a later statement,
   duplicate and reserved names are refused, failed definitions leave no entry, and receipts
   refuse dependencies on these definitions.
6. **Session CTAS.** Done when the snapshot survives across statements and is charged to the
   session budget, cancellation and limit failures leave no partial table, and a deterministic
   receipt for a later query verifies with the same captured rows.
7. **Local `COPY TO`.** Done when CSV and Parquet round-trip through the existing readers and
   failure, cancellation, an existing destination and a receipt request leave the destination
   unchanged.
8. **HTTPS Parquet in SQL.** Done when a fixture serving HEAD and byte ranges gives the same
   rows through SQL and #610's argument path, range and redirect refusals and cancellation are
   tested, and sandbox SQL or a receipt request sends no request.

[duckdb-config]: https://duckdb.org/docs/stable/configuration/overview.html
[duckdb-security]: https://duckdb.org/docs/stable/operations_manual/securing_duckdb/overview.html
[nuthatch-duckdb]: ../research/replacing-duckdb/01-duckdb-surface.md
[remote-parquet]: https://github.com/nuthatch-org/burrmill/pull/610
