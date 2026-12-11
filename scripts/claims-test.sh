#!/usr/bin/env bash
# Self-test for claims-check.sh, on a throwaway tree.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
reset() {
  rm -rf "$tmp/t"; mkdir -p "$tmp/t/crates/x" "$tmp/t/docs/bench" "$tmp/t/docs/rfc" "$tmp/t/changelog.d" "$tmp/t/vendor/v"
  printf '# x\nPlain.\n' > "$tmp/t/README.md"
  printf '# Changelog\n\n## 1.0.0\n\n- old\n' > "$tmp/t/CHANGELOG.md"
  printf '[package]\ndescription = "SQL over Parquet."\n' > "$tmp/t/crates/x/Cargo.toml"
  : > "$tmp/t/docs/bench/claims-allowed.txt"
}
expect() { # want name
  local rc=0; "$here/claims-check.sh" --root "$tmp/t" >/dev/null 2>&1 || rc=$?
  [ "$rc" -eq "$1" ] || fail "$2: exit $rc, wanted $1"
}
reset; expect 0 "clean tree"
reset; echo 'It is Faster than DuckDB.' >> "$tmp/t/README.md"; expect 1 "README"
reset; echo 'Beats DuckDB on Q1' >> "$tmp/t/README.md"; expect 1 "README beats"
reset; echo 'twice as fast, faster than it' >> "$tmp/t/CHANGELOG.md"; expect 1 "CHANGELOG"
reset; echo '- faster than duckdb' > "$tmp/t/changelog.d/a.md"; expect 1 "fragment"
reset; sed -i 's/SQL over Parquet/Beats DuckDB/' "$tmp/t/crates/x/Cargo.toml"; expect 1 "description"
reset; printf '# faster than duckdb\n' >> "$tmp/t/crates/x/Cargo.toml"; expect 0 "non-description Cargo.toml line"
reset; echo 'faster than duckdb' > "$tmp/t/docs/rfc/r.md"; expect 0 "docs/rfc excluded"
reset; echo 'faster than duckdb' > "$tmp/t/vendor/v/Cargo.toml"; expect 0 "vendor excluded"
reset; echo 'Faster than DuckDB.' >> "$tmp/t/README.md"; printf '# why\nFaster than DuckDB.\n' > "$tmp/t/docs/bench/claims-allowed.txt"; expect 0 "allowed"
reset; echo 'Beats DuckDB.' >> "$tmp/t/README.md"; printf 'Faster than DuckDB.\n' > "$tmp/t/docs/bench/claims-allowed.txt"; expect 1 "other claim not allowed"
echo "claims-test: ok"
