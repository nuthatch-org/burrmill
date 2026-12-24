# Verify

Run this end to end, in order, before opening or updating a PR. A step passes when it has been run
and exits 0. **A step that was skipped, cancelled or could not run is not a pass**: say so in the PR
body, with the reason. The same goes for a failure that also happens on `origin/main`: it is not yours
to fix in this PR, but report it, with the command that reproduces it.

## 0. Setup

- `yatr` 1.5.0 (the version in `.github/workflows/ci.yml`), `cargo-deny`, the toolchain in
  `rust-toolchain.toml`, `jq`, and network access.
- wasm32 compiles C (`zstd-sys`), and `demo/build.sh` looks for `clang` on `PATH` (setting
  `CC_wasm32_unknown_unknown` does not satisfy it). Where LLVM is installed under a version, for
  example:

  ```sh
  export PATH=/usr/lib/llvm-18/bin:$PATH
  ```

- `engine-size`, `demo-build` and `sqllogictest` read `./target`. If `CARGO_TARGET_DIR` is set,
  unset it or make `target` a symlink to it.
- On a machine short of memory, lower `CARGO_BUILD_JOBS`, and `SLT_JOBS` (sqllogictest runs one
  file per CPU otherwise).

## 1. Commit, then see what you touched

`attribution` and `changelog-check` read commits, not the working tree.

```sh
git fetch origin
yatr affected origin/main
```

Expect exit 0 and a list of tasks. Use it with the table in step 3.

## 2. The CI command

```sh
yatr run --agent ci
```

Expect exit 0, a line starting `ok` for each task, a last line starting `OK:` and no `FAIL` or `skip`
line. `ok <task> (cached)`, an unchanged task restored from cache, is a pass. Allow half an hour or more on a cold or busy machine.

On `FAIL`, read `.yatr/logs/<task>.log`, fix the cause, rerun that task
(`yatr run --agent <task>`), then run `ci` again: a failure cancels the tasks that had not finished.

## 3. Targeted checks for what changed

`ci` runs `cargo test`'s fast half only. Run every row that matches.

| Changed | Run |
|---|---|
| Anything that can change an answer (`crates/burrmill/`, `crates/burrmill-arith/`, `vendor/`) | step 3a |
| The sandbox: statement admission, names, limits, errors | step 3b |
| `crates/burrmill-ingest/` | `SECONDS_PER_TARGET=60 FUZZ_TARGET=csv yatr run --agent fuzz` |
| SQL rewrites and the dialect | `SECONDS_PER_TARGET=60 FUZZ_TARGET=sql yatr run --agent fuzz` |
| The tab (`crates/burrmill-wasm/`, `demo/`, ingest, or the engine on wasm32) | step 3c |
| `crates/burrmill-cli/`, `install.sh`, the README quickstart | step 3d |
| `yatr.toml` | `yatr check && yatr agents --write`, then commit `AGENTS.md` |

The `fuzz` rows need a nightly toolchain and
`cargo +nightly install cargo-fuzz --locked --version 0.13.2`.

### 3a. Answers

```sh
yatr run --agent generated-folds asof determinism
CASES=1000 SEED=7 cargo run --locked -p burrmill-bench --release -- fuzz
```

Expect an `ok` line per task, then exit 0 and a last line starting `FUZZ` that has `looser=0` and `differ=0` (this
builds a bundled DuckDB, which is slow the first time). A generated failure names a seed: rerun it with
`BURRMILL_SEED=<n>`; a fuzz difference with `SEED=<n> CASES=1 PRINT=1`.

### 3b. Sandbox

```sh
cargo test --locked -p burrmill --features datafusion --test sandbox_corpus --test receipt_corpus
```

Expect `test result: ok` for both. A case that is no longer refused, or a receipt that moved, is a
finding ([docs/SECURITY.md](docs/SECURITY.md)); do not edit the expectation to pass.

### 3c. The tab

```sh
cargo install wasm-bindgen-cli --version 0.2.127 --locked   # the pin in crates/burrmill-wasm/Cargo.toml
yatr run --agent demo-test
```

Expect `ok demo-build` and `ok demo-test`. It installs the demo's npm packages and Chromium, and
serves on port 18747, which must be free.

### 3d. The binary

```sh
cargo build --locked -p burrmill-cli
BURRMILL="$PWD/target/debug/burrmill" sh scripts/quickstart.sh
d=$(mktemp -d) && BURRMILL_INSTALL_DIR="$d" sh install.sh && BURRMILL="$d/burrmill" sh scripts/quickstart.sh
```

Expect `quickstart: ok (...)` twice: your build, then the latest release as `install.sh` delivers it.

## 4. The PR body

Paste the output of step 2 and of each step 3 row you ran, and name the rows that do not apply.
Save the body to a file and check it before posting:

```sh
scripts/check-attribution.sh --text body.md
```

Expect exit 0 and no output.

## 5. After pushing

```sh
gh pr checks <number> --watch --fail-fast
```

Expect every check to pass. This is where the jobs `ci` leaves out run: `demo`, `cli-musl` (needs
`musl-gcc` to run locally) and `quickstart`.
