#!/usr/bin/env bash
# Claim guard: no "faster than DuckDB" claim in README.md, a crate's `description` in a Cargo.toml,
# or the release notes (CHANGELOG.md and the changelog.d/ fragments that fold into it), until
# the measured overall TPC-H SF10 ratio to DuckDB is under 1.0.
#
#   claims-check.sh [--root DIR]     (default: the repository root)
#
# Matches case-insensitively: "faster than duckdb", "beats duckdb", "faster than it". docs/rfc and
# vendor/ are not scanned. docs/bench/claims-allowed.txt lists exemptions, one fixed string per
# line (blank lines and # comments ignored); a matching line that contains one is allowed. It stays
# empty until a measured overall ratio under 1.0 is recorded in docs/bench. Exit 1 on a claim.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
while [ $# -gt 0 ]; do
  case $1 in
    --root) root=${2:?}; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
cd "$root"

pattern='faster than duckdb|beats duckdb|faster than it'
allowed=docs/bench/claims-allowed.txt
allow=$(mktemp)
trap 'rm -f "$allow"' EXIT
if [ -f "$allowed" ]; then grep -v -e '^[[:space:]]*$' -e '^[[:space:]]*#' "$allowed" > "$allow" || true; fi

status=0
scan() { # file, filter: all|description
  local f=$1 hits
  [ -f "$f" ] || return 0
  hits=$(grep -n -i -E "$pattern" "$f" || true)
  if [ "$2" = description ]; then hits=$(printf '%s\n' "$hits" | grep -E '^[0-9]+:[[:space:]]*description[[:space:]]*=' || true); fi
  [ -n "$hits" ] || return 0
  while IFS= read -r line; do
    if [ -s "$allow" ] && printf '%s\n' "$line" | grep -q -F -f "$allow"; then continue; fi
    echo "claims-check: $f:$line" >&2
    status=1
  done <<< "$hits"
}

scan README.md all
scan CHANGELOG.md all
for f in changelog.d/*.md; do scan "$f" all; done
while IFS= read -r f; do scan "$f" description; done < <(find . -name Cargo.toml -not -path './vendor/*' -not -path '*/target/*' -not -path './docs/rfc/*' -not -path './.git/*' | sort)

if [ "$status" -ne 0 ]; then
  echo "claims-check: no faster-than-DuckDB claims until the overall TPC-H SF10 ratio is measured under 1.0 (docs/bench/claims-allowed.txt)" >&2
fi
exit "$status"
