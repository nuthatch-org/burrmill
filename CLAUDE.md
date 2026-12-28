@AGENTS.md

## Invariants

- **Exact or refused.** Never wrap, round silently or return a plausible wrong answer.
- **No C++ DuckDB in anything shipped.** It lives only in `burrmill-bench`; `burrmill`'s default
  features also have no DataFusion.
- **SQL is untrusted**: read only, only what the host registered, bounded memory and time.
- **Never weaken, skip or delete a test, corpus case or baseline to get green.** The sqllogictest
  files are a ratchet: `docs/bench/sqllogictest.sh --update` is for improvements.
- **No "faster than DuckDB" claim** unless `docs/bench/claims-allowed.txt` allows it.
- **No AI-tool attribution** in commit messages, PR titles or PR bodies.
- Performance claims are measured, with parity checked first (`docs/bench/method.md`).
- Do not run `cargo fmt --all`: it rewrites `vendor/`. An edit under `vendor/` is recorded in
  `vendor/README.md`.

## Read before deciding

- [docs/PRODUCT.md](docs/PRODUCT.md): what to build, and what may be claimed.
- [docs/DESIGN.md](docs/DESIGN.md): layers, crate boundaries, what an answer must hold to.
- [docs/SECURITY.md](docs/SECURITY.md): the attacker and the rules.

## Before a PR

Run [verify.md](verify.md) end to end before opening or updating a PR, and paste its output in the
PR body.
