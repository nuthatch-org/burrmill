#!/usr/bin/env bash
# On a PR: a change under crates/ must add, change or delete a file in changelog.d/, and
# CHANGELOG.md's Unreleased section must not gain a bullet. A version section may change only when
# the same diff deletes fragments (that is what changelog-fold does).
#
#   changelog-check.sh [--base REF] [--head REF]     (default origin/main, HEAD)
#
# Compares merge-base(BASE, HEAD) with HEAD. Changes under a tests/ directory in crates/ do not
# need a fragment. Exit 1 on a violation, 2 on a usage error.
set -euo pipefail

base=origin/main
head=HEAD
while [ $# -gt 0 ]; do
  case $1 in
    --base) base=${2:?}; shift 2 ;;
    --head) head=${2:?}; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
mb=$(git merge-base "$base" "$head")

# Unreleased's lines, or every other line, of CHANGELOG.md at a revision.
section() { # rev: unreleased|rest
  git show "$1:CHANGELOG.md" 2>/dev/null | awk -v want="$2" '
    /^## / { in_u = ($0 == "## Unreleased") }
    (want == "unreleased") == in_u { print }'
}

status=0
fail() { echo "changelog-check: $*" >&2; status=1; }

# Taking bullets out of Unreleased (the move into fragments, a fold) is fine; a new bullet is not.
added=$(comm -13 <(section "$mb" unreleased | grep '^- ' | sort -u) \
                 <(section "$head" unreleased | grep '^- ' | sort -u) || true)
if [ -n "$added" ]; then
  fail "a bullet was added to CHANGELOG.md's Unreleased section; add a fragment under changelog.d/ instead (changelog.d/README.md)"
fi

changes=$(git diff --name-status --no-renames "$mb" "$head")
frag_any=$(printf '%s\n' "$changes" | awk -F'\t' '$2 ~ /^changelog\.d\/.+\.md$/ && $2 != "changelog.d/README.md"' | wc -l)
frag_del=$(printf '%s\n' "$changes" | awk -F'\t' '$1 == "D" && $2 ~ /^changelog\.d\/.+\.md$/ && $2 != "changelog.d/README.md"' | wc -l)

if [ "$(section "$mb" rest)" != "$(section "$head" rest)" ] && [ "$frag_del" -eq 0 ]; then
  fail "CHANGELOG.md changed outside Unreleased without deleting fragments; version sections change only through changelog-fold"
fi

crates=$(printf '%s\n' "$changes" | awk -F'\t' '$2 ~ /^crates\// && $2 !~ /\/tests\//' | wc -l)
if [ "$crates" -gt 0 ] && [ "$frag_any" -eq 0 ]; then
  fail "crates/ changed but no file under changelog.d/ was added or changed; add changelog.d/<short-slug>.md (changelog.d/README.md)"
fi

[ $status -eq 0 ] && echo "changelog-check: ok"
exit $status
