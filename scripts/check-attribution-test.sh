#!/usr/bin/env bash
# Runs check-attribution.sh over scripts/attribution-fixtures: bad-* must fail, good-* must pass,
# then over a throwaway git history and a PR event payload.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
check=$here/check-attribution.sh
fx=$here/attribution-fixtures
fail=0

expect() { # want(0|1), description, args...
  local want=$1 desc=$2 got=0
  shift 2
  "$check" "$@" > /dev/null 2>&1 || got=$?
  if [ "$got" -ne "$want" ]; then echo "FAIL: $desc (exit $got, wanted $want)"; fail=1; else echo "ok: $desc"; fi
}

for f in "$fx"/bad-*.txt; do expect 1 "$(basename "$f")" --text "$f"; done
for f in "$fx"/good-*.txt; do expect 0 "$(basename "$f")" --text "$f"; done
for f in "$fx"/bad-*.json; do expect 1 "$(basename "$f")" --event "$f" --base HEAD; done
for f in "$fx"/good-*.json; do expect 0 "$(basename "$f")" --event "$f" --base HEAD; done

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git -C "$tmp" init -q -b main
git -C "$tmp" config user.email t@example.com
git -C "$tmp" config user.name t
git -C "$tmp" commit -q --allow-empty -m "root"
git -C "$tmp" checkout -q -b topic
git -C "$tmp" commit -q --allow-empty -m "clean one"
expect_in() { (cd "$tmp" && "$check" --base main --head HEAD > /dev/null 2>&1); }
if expect_in; then echo "ok: clean range"; else echo "FAIL: clean range"; fail=1; fi
git -C "$tmp" commit -q --allow-empty -F "$fx/bad-coauthor-claude.txt"
if expect_in; then echo "FAIL: range with a bad commit passed"; fail=1; else echo "ok: range with a bad commit"; fi
# A bad commit already on the base is not the PR's.
git -C "$tmp" checkout -q main
git -C "$tmp" commit -q --allow-empty -F "$fx/bad-generated-with.txt"
git -C "$tmp" checkout -q -b topic2 topic~1
git -C "$tmp" commit -q --allow-empty -m "another clean"
if expect_in; then echo "ok: base history ignored"; else echo "FAIL: base history flagged"; fail=1; fi

exit "$fail"
