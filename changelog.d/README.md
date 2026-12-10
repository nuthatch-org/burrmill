# Changelog fragments

A PR that changes `crates/` adds one file here, `changelog.d/<short-slug>.md`, instead of editing
`CHANGELOG.md`. The slug names the change (`dictionary-strings-q12-q16`), not the PR number.
The file holds the PR's "Unreleased" bullets as they should read in the release notes: one bullet
per line, each starting `- `, no headings, no blank lines, the issue reference in brackets at the
end, as in `(#427)`. A release folds the fragments into `CHANGELOG.md` in file name order and
deletes them: `yatr run changelog-fold -- X.Y.Z` (`docs/releasing.md`).
