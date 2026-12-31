# #754: named timezone and unrelated stale Arrow field

Comparison blocked: GitHub's PR API returned HTTP 401 for #755 and #756.
Neither implementation was retrieved or compared. No runtime conclusions follow.

The local baseline is d236e54. Reading
`crates/burrmill-ingest/src/parquet.rs` shows that `micros` removes timezone
metadata after converting to microseconds. The existing Parquet test exercises
`+02:00`, not a named timezone, and expects UTC epoch microseconds with no zone.
This is source inspection only, not a measured result for either PR.

The pending regression must write a valid Arrow timestamp with a named timezone
and an unrelated stale field name in the embedded Arrow schema, alongside a
matching-metadata control. Check both files through each PR's ingest and SQL
paths, with full scans and timestamp-only projection. Assert epoch values and
reported types separately, and record loss of the named timezone independently
of epoch preservation. Validate the fixture before interpreting reader failures.

No fixture or regression was added because the two implementations could not be
inspected. Resume with authenticated access to both PRs.
