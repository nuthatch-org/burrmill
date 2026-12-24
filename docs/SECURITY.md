# Security

How to make a security call in Burrmill. The contracts themselves are in
[sandbox.md](sandbox.md) (SQL the host did not write) and [browser.md](browser.md) (what leaves a
tab). Read the one that covers your change; this page does not replace either.

## Who is attacking

Someone who writes the whole statement, a customer or an LLM agent, and reads whatever comes back,
error text included. Also someone who writes the file: ingest treats CSV, JSON and Parquet as
untrusted.

## Rules

- **Read only, and only what the host registered.** No file, URL, setting, other statement's state
  or unintended registration is reachable from SQL. `Engine` registers no table factory and no file
  function, because a stock DataFusion context will read `/etc/hosts`.
- **The host binds files; SQL never opens them.** Paths and `https://` URLs on the CLI's command
  line are host actions.
- **Allow by list, fail closed.** An unknown statement kind or table function is refused. A new
  DataFusion function or feature is audited before it is reachable (`tests/df_functions.rs`).
- **Everything an attacker sizes is bounded**: statement length, nesting, relations, value size,
  memory, spill, time. A new operator or function says what bounds it.
- **Nothing a statement says turns into a panic, a hang or a stack overflow.** Planning and running
  have their own threads; a panic is returned as `Internal`, not unwound into the host.
- **Errors and plans leak.** Error text is clipped, and hosts of untrusted SQL turn `EXPLAIN` off.
  Do not put paths or hidden registration names into messages.
- **Hidden names stay unnameable**: `__raw`, `__hot` and `__union`, in any spelling.
- **In the tab, no cell leaves unless [browser.md](browser.md) says that mode sends it.** A change
  to what is sent updates that page and its canary tests in the same PR.
- **A receipt names its inputs by their bytes.** `corpus/receipts` holds answers a release must not
  move; if one moves, the CHANGELOG says so.
- **Supply chain**: `deny.toml`, exact pins, actions pinned by SHA, release archives checked against
  `SHA256SUMS` by `install.sh`.

## Changing the sandbox

- A new attack gets a case in `corpus/sandbox/`, which `tests/sandbox_corpus.rs` runs.
- A case that is not refused is a finding. Fix it, or mark it `gap` and list it under "What it does
  not defend" in [sandbox.md](sandbox.md). Never weaken the expectation to make it pass.
- A trusted local mode is a draft design ([RFC-0048](rfc/RFC-0048-trusted-local-session.md)). Until
  it is accepted and built, every session is a sandbox.

## What is not defended

Read the list in [sandbox.md](sandbox.md) before promising anything: an engine opened without a
budget or a statement run without a deadline, `sql_receipt` and `verify_receipt` for untrusted
callers, fair share between tenants, side channels and bugs in the dependencies are all outside it.
