# Hot-symbol ASOF LEFT JOIN (#735)

The `hot_symbol_history_growth` regression uses 64 fixed, unique probe timestamps,
one unmatched probe, and unique right timestamps for one symbol. Histories are
bounded at 128, 512 and 2,048 rows. The independent linear nearest-row oracle
compares every output column, including the unmatched row's NULLs.

Set BURRMILL_ASOF_HISTORY and BURRMILL_ASOF_THREADS (1 or 4) and run only this
test with `--exact --nocapture`. Run each combination in a fresh test process
under `/usr/bin/time -l` on macOS to capture maximum resident set size in bytes
and process elapsed time. The test prints query elapsed time separately, including
planning and result conversion but excluding input generation and the oracle.
Use the shared build cache and release-dev profile. Do not time compilation.

The eligible inequality-pair counts are 8,064, 32,256 and 129,024, respectively.
These are input-derived counts, not measured physical operator row counts.
Output remains 64 rows. Process peak memory includes engine, SQL VALUES parsing,
and oracle allocations; it cannot isolate candidate materialisation.

## Local outcome

No elapsed-time or peak-memory measurements were obtained. CI stopped at
`deny`: the advisory database lock under the Cargo home was read-only.
The worker rules prohibit retrying around permission errors. The regression
is therefore uncompiled and unverified; no performance conclusion is warranted.
