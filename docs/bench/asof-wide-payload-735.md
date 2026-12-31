# ASOF wide right payload investigation (#735)

Status: blocked before measurement. This is not a benchmark result.

The requested separate checks of #736 and #737 require their definitions.
Both `gh issue view 736 --json title,body` and
`gh issue view 737 --json title,body` returned:

```text
HTTP 401: Requires authentication (https://api.github.com/graphql)
```

No alternate authentication route was attempted. The checked-out revision was
`d236e54` on `agent/q-20261231-152002-60d`. Neither ticket's scope or implementation
revision has been established. No query was run; peak RSS, spill bytes,
completion and nearest-row correctness are all unmeasured.

Once access is restored, establish the scope and revision of each ticket
separately. For each, keep right-row ids, narrow equality keys, timestamps,
left probes, input order and memory budget identical across payload widths.
Compare id-only projection with id-and-payload projection in fresh processes.
Check every returned id and payload against an independent nearest-row oracle,
including unmatched probes. Record the budget, row counts, widths, execution
revision, peak process RSS, cumulative spill bytes, exit status and oracle
mismatches for each case. Distinguish budget failures from incorrect matches;
missing metrics must remain unknown rather than being reported as zero.

The worktree cache inspection reported `shared=false`, no sccache and zero
local target bytes. No cache initialisation was attempted.

Required validation `yatr run --agent ci` failed at `engine-size` with
`error[E0463]: can't find crate for core`; the wasm32-unknown-unknown target
is unavailable. Two tasks passed and fifteen were cancelled.
