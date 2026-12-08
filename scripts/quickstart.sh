#!/bin/sh
# Run the README quickstart against an installed `burrmill` (the one on PATH, or $BURRMILL).
# CI installs the latest release with install.sh and runs this; run it by hand the same way.
set -eu
bm=${BURRMILL:-burrmill}
dir=$(mktemp -d 2> /dev/null || TMPDIR=/tmp mktemp -d)
trap 'rm -rf "$dir"' EXIT INT TERM
cd "$dir"

fail() { printf 'quickstart: %s\n' "$*" >&2; exit 1; }
same() { [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"; }

printf 'who,amount\nann,10\nbob,5\nann,7\ncy,3\n' > trades.csv
want='who,total
ann,17
bob,5
cy,3'

got=$("$bm" q "SELECT who, SUM(amount) AS total FROM trades GROUP BY who ORDER BY who" trades.csv)
same "$got" "$want" "csv query"

"$bm" q "SELECT * FROM trades" trades.csv --format parquet --out ./my.parquet
got=$("$bm" q "SELECT who, SUM(amount) AS total FROM my GROUP BY who ORDER BY who" ./my.parquet --receipt r.json)
same "$got" "$want" "parquet query"
"$bm" verify r.json ./my.parquet 2> verify.txt
grep -q '^verified: ' verify.txt || fail "verify did not print 'verified: '"
got=$("$bm" q "SELECT COUNT(*) FROM t" t=./my.parquet)
same "$got" "count_star()
4" "NAME=PATH query"

# Refusals exit non-zero with a message, not a wrapped answer.
if "$bm" q "SELECT 9223372036854775807 + amount FROM trades" trades.csv > /dev/null 2> err.txt; then fail "overflow was not refused"; fi
grep -q 'overflow' err.txt || fail "overflow refusal says nothing about overflow"
if "$bm" q "SELECT [1, 2] AS l FROM trades" trades.csv --format csv --out nested.csv 2> err.txt; then
    fail "a list column was written to CSV"
fi
grep -q 'Nested type' err.txt || fail "nested refusal says nothing about a nested type"
echo "quickstart: ok ($("$bm" --version 2> /dev/null || echo burrmill))"
