# Oversized-key residual LEFT JOIN regression: blocked

The supplied checkout does not contain the prerequisites described as #653 and
#691. The experimental join in `crates/burrmill/tests/df_joinmicrobench.rs`
partitions once into 16 buckets. `partitioned_hash_join` loads each bucket and
builds a hash table; when that table cannot reserve memory, it calls
`MiniPool::spill_fullest`. There is no recursive repartition or oversized-key
fallback to observe. Once no spill candidate remains, `spill_fullest` panics.

The join returns aggregate inner, exists and not-exists counts. Its inner count
adds every equal-key build row without a residual predicate. The inequality is
used only for exists/not-exists. It does not produce LEFT JOIN pairs.
Consequently an independent pair-multiplicity oracle here would require first
implementing the missing join features, rather than exercising their interaction.
No fallback execution or correctness result is claimed.

Production `SpillingJoins` in `crates/burrmill/src/df/spillingjoins.rs` substitutes
`SortMergeJoinExec` for oversized hash joins. This is a different mechanism from
the requested experimental repartition fallback.

Validation attempted: `yatr run --agent ci`. `agents-check` and `fuzz-lock`
passed; `engine-size` failed with `error[E0463]: can't find crate for core`
because `wasm32-unknown-unknown` is not installed. Remaining tasks were cancelled.

Required to continue: supply the branch containing #653 and #691, and install the
WebAssembly target for the pinned Rust toolchain. Then force repartitioning with
one oversized key, cover zero/one/several residual matches per left row, compare
full pair multisets with a nested loop, and assert the fallback execution counter.
