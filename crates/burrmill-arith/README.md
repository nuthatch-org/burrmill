# burrmill-arith

Burrmill's exact integer kernel: arithmetic that refuses rather than wraps.

- `checked_add_i128`, `checked_sub_i128`, `checked_neg_i128`, `checked_mul_i128`, the same four
  for `i64`, and `SumI128`, an accumulator that refuses to leave `i128`.
- `Limbs`, for `[u64; 2]` to `[u64; 5]`: two's complement integers of 128 to 320 bits, limb 0
  lowest. It has checked add, subtract and negate, small multiply and divide, magnitude and sign,
  `i128` and 256-bit conversions, and little-endian bytes.

It has no dependencies and no `unsafe`, it is `no_std`, and it never allocates. `burrmill` uses it
for `exec::checked` (`checked_add`, `checked_neg`, `CheckedSumI128`) and for `df::wide::Wide<N>`,
whose generic code takes a `[u64; N]: Limbs` bound. What stays in `burrmill` is what needs `arrow`
or `String`: the error messages, the `i256` bridge, text parsing and `Display`.

## One source, two builds

| File | Cargo | Rattle |
|---|---|---|
| `src/lib.rs` | the crate root: `#![no_std]`, `mod checked; mod limbs;` | not read |
| `src/lib.rt` | not read | the crate root with `#![total]` |
| `src/checked.rs`, `src/limbs.rs` | compiled | compiled, in Rattle's Rust dialect |
| `src/limbs_proof.rt` | not compiled | decision branches with contracts |
| `tests/kernel.rs`, `tests/proof_source.rs` | `cargo test` | not read |
| `specs/`, `proofs/` | not read | AnTT, checked by the build |
| `Cargo.toml` | workspace member | not read |
| `BUILD.bazel`, `MODULE.bazel`, `.bazelrc`, `.bazelversion`, `Rattle.toml` | not read | the `rattle_library` and its module |

Rattle reads a `.rs` file in its Rust dialect. That file can hold no contract (`requires`,
`ensures`, `#[total]` and the like), but **the crate's marks apply to it**, so `#![total]` on the
`.rt` root covers both shared files. The dialect turns every `+`, `-`, `*`, `/`, `%`, index and slice
into a check that aborts, and under `#![total]` each check becomes a goal: the abort must be
unreachable. The sources are written to make those goals small:

- **No loops.** Each limb chain (add with carry, negate, multiply-add, divide) is unrolled by
  `macro_rules!` for each width, so there is no loop invariant and nothing for termination.
- **Literal indices into fixed arrays.** `self[2]` on a `[u64; 3]`.
- **No operator that can overflow.** Limb arithmetic is `overflowing_add`, `wrapping_mul`,
  `wrapping_add`, `checked_div` and `checked_rem`. The small multiply's bound
  `(2^64 - 1)^2 + (2^64 - 1) < 2^128` is a comment and a spec (`MulStep`), not a goal.
- **Byte offsets after an explicit length check** in the same function (`read_limb`, `write_limb`).
- **Every refusal is a value.** `checked_div_small` and `divrem_small` return `None` for a divisor of
  0, and `read_le` returns `None` for a short slice. Where `burrmill` used to panic (a short slice, a
  zero divisor), the panic is now its own `expect` or `assert!`, outside the crate that the local build checks.

Things that need care when editing:

- Keep the roots’ shared modules and exports in sync. Only Rattle loads `limbs_proof`.
- `BUILD.bazel` sets `root = "src/lib.rt"`. Without it Rattle's rule refuses the package, since
  `src/` holds both `lib.rs` and `lib.rt`.
- `crate_edition = "2021"` matches the workspace's edition. Rattle's dialect defaults to 2024 rules.
- A `.rt` file has only `cfg(test)`, and a `.rs` file under Rattle sees no Cargo feature unless the
  rule sets `crate_features`. So the shared files use no `cfg`. Cargo's tests are in `tests/`, not in
  `#[cfg(test)]` modules, because Rattle proves a crate's `#[test]` functions too, and `assert!` can
  panic.

## What is checked, and what is only stated

**Total, per a passing local `bazel build` (CI does not run Bazel).** No function in `checked.rs` or
`limbs.rs` can panic or loop forever, and none has undefined behaviour. That covers every
`Limbs` method at every width and every checked function, including the trait's default methods,
which Rattle checks for each impl that inherits them. The default tactic (`proofs/Lib.antt`)
closes every goal; `proofs/` names no goal by hand, and nothing is assumed. A goal that an edit
leaves open fails the build, which prints it with what is known at that point, and it then goes in
`proofs/` by name. For example, `Some(a * b)` in place of `a.checked_mul(b)` fails the build with
an open `mul-allowed` goal.

**Decision branches: parity-tested, proofs partial.** `src/limbs_proof.rt` takes the signs, flags and helper
results as inputs at each width. Addition refuses exactly when equal operand signs differ from
the sum’s sign. Negation refuses exactly when the minimum flag is set. Subtraction passes through
the checked sum if negation succeeded. Otherwise it returns the sign-flipped value for a negative
left operand and refuses for a nonnegative one. `tests/proof_source.rs` compares these branches
with the Rust bodies after substituting names for the helper calls, so the twin is held to the Cargo code by source text; the refusal claims below are not proved from it.

**Stated in `specs/Lib.antt`, not proved: refusal soundness.** `Checked k exact result` says
that a checked operation at `64 k` bits returns `some r` only when the exact integer `exact` fits,
and then `r` reads as `exact`, and returns `none` only when `exact` does not fit. `AddRefuses`,
`SubRefuses` and `NegRefuses` apply it to the limb kernel. `CarryStep` and `MulStep` are the carry
chain's and the small multiply's bounds. The 64- and 128-bit functions in `checked.rs` wrap
primitive `checked_*` methods whose refusal contracts are in Rattle's `core`.

Until the refusal claims are proved, the evidence for them is the Cargo tests in
`tests/kernel.rs`. At 128 bits every operation is compared with `i128`'s own checked methods. At
every width the tests check the overflow rule against an independent carry-in/carry-out test, the
round trips `(a + b) - b`, `(a - b) + b`, `--a` and `q * d + r`, `MIN`/`MAX` at the edges, carries
that run through every limb, and byte and 256-bit round trips. `burrmill`'s own `df::wide` and
`exec::checked` tests run on top of the kernel.

## Building

Cargo, from the workspace root:

```sh
CARGO_BUILD_JOBS=4 cargo test -p burrmill-arith
CARGO_BUILD_JOBS=4 cargo clippy -p burrmill-arith --all-targets
```

### Proving it

You need a finished Rattle checkout (its `bootstrap.sh` has built `build/rattle`) and Bazel 9
(`.bazelversion`). Run Bazel from this folder, which holds the crate's `MODULE.bazel`:

```sh
cd crates/burrmill-arith
export RATTLE_DIR=/path/to/rattle/rattle  # directory containing MODULE.bazel and build/rattle
bazel build //... --override_module=rattle="$RATTLE_DIR"
```

The build passes only if every goal is closed. Its proof steps are the `Checking the contracts`
and `Checking the theorem` actions of `//:burrmill_arith` and `//:burrmill_arith.tests`; after a
`bazel clean` they all run again. `bazel run //:burrmill_arith.dev` (same flag) rechecks only what
changed and prints open goals, and `crotalus check` validates `Rattle.toml` and the layout, offline.

Bazel needs the override on each build or run. It reads the checkout directly and ignores
`Rattle.toml`. For crotalus, the manifest uses `../../../rattle/rattle`, assuming sibling Burrmill
and Rattle repositories. With a different layout, use the Bazel command above.

Two things the Cargo build accepts and Rattle's doesn't, found by the first local Bazel build:

- Rattle's `core` has no `fmt`, so a shared `.rs` file can't derive or name `Debug`. `SumI128`'s
  `Debug` is written out in `lib.rs`, Cargo's root, and prints what the derive printed (a test in
  `tests/kernel.rs` holds it to that).
- Every operator in an `.antt` spec is imported, `◌⊎◌` from `std.Logic` included.

## Next

To prove `AddRefuses`, `SubRefuses` and `NegRefuses`, relate the helper results to `signed`.
For example, the proof needs to know that `is_min` recognizes exactly `least k` and that
`wrapping_neg` computes the two’s complement. Rattle takes method contracts from the trait,
so a width-specific implementation cannot add its own `ensures` clause.
