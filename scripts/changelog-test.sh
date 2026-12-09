#!/usr/bin/env bash
# Self-test for changelog-fold.sh and changelog-check.sh, on throwaway copies and a throwaway repo.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

# fold: file name order, bullets above the newest version, fragments gone, README kept.
mkdir "$tmp/f"
printf -- '- b one\n' > "$tmp/f/b.md"
printf -- '- a one\n- a two\n' > "$tmp/f/a.md"
echo "# readme" > "$tmp/f/README.md"
printf '# Changelog\n\n## Unreleased\n\nPointer.\n\n## 1.0.0 - 2026-01-01\n\n- old\n' > "$tmp/c.md"
"$here/changelog-fold.sh" 1.1.0 --date 2026-02-02 --dir "$tmp/f" --changelog "$tmp/c.md" > /dev/null
want=$(printf '# Changelog\n\n## Unreleased\n\nPointer.\n\n## 1.1.0 - 2026-02-02\n\n- a one\n- a two\n- b one\n\n## 1.0.0 - 2026-01-01\n\n- old\n')
[ "$(cat "$tmp/c.md")" = "$want" ] || fail "fold output differs"
[ "$(ls "$tmp/f")" = README.md ] || fail "fragments not deleted"
"$here/changelog-fold.sh" 1.1.0 --dir "$tmp/f" --changelog "$tmp/c.md" 2>/dev/null && fail "fold with no fragments passed"
printf -- '- x\n' > "$tmp/f/x.md"
"$here/changelog-fold.sh" 1.1.0 --dir "$tmp/f" --changelog "$tmp/c.md" 2>/dev/null && fail "fold of an existing version passed"
printf 'not a bullet\n' > "$tmp/f/x.md"
"$here/changelog-fold.sh" 1.2.0 --dir "$tmp/f" --changelog "$tmp/c.md" 2>/dev/null && fail "fold of a non-bullet passed"

# check: one repo, one branch per case.
r=$tmp/r
git init -q -b main "$r"
cd "$r"
git config user.email t@example.com; git config user.name t
mkdir -p crates/x/src crates/x/tests changelog.d
printf '# Changelog\n\n## Unreleased\n\nPointer.\n\n## 1.0.0 - 2026-01-01\n\n- old\n' > CHANGELOG.md
echo "# frag" > changelog.d/README.md
echo a > crates/x/src/lib.rs; echo a > crates/x/tests/t.rs; echo '- o' > changelog.d/old.md
git add -A; git commit -qm base
expect() { # name want(0|1) -- runs the check on HEAD against main
  local rc=0; "$here/changelog-check.sh" --base main --head HEAD >/dev/null 2>&1 || rc=$?
  [ "$rc" -eq "$1" ] || fail "$2: exit $rc, wanted $1"
}
case_() { git checkout -q main; git checkout -q -b "$1"; }
case_ none;        echo b > docs.txt; git add -A; git commit -qm c;               expect 0 "no crates change"
case_ code-only;   echo b > crates/x/src/lib.rs; git add -A; git commit -qm c;    expect 1 "crates change without fragment"
case_ tests-only;  echo b > crates/x/tests/t.rs; git add -A; git commit -qm c;    expect 0 "tests-only change"
case_ with-frag;   echo b > crates/x/src/lib.rs; echo '- n' > changelog.d/n.md; git add -A; git commit -qm c; expect 0 "crates change with fragment"
case_ edit-unrel;  echo b > crates/x/src/lib.rs; echo '- n' > changelog.d/n.md
  sed -i 's/^Pointer\./Pointer.\n- sneaky/' CHANGELOG.md; git add -A; git commit -qm c;  expect 1 "Unreleased edit"
case_ rm-unrel;    sed -i 's/^Pointer\./Pointer.\n- b/' CHANGELOG.md; git commit -qam seed; git checkout -q -b rm2; sed -i '/^- b$/d' CHANGELOG.md; echo '- n' > changelog.d/n.md; git add -A; git commit -qm c
  "$here/changelog-check.sh" --base rm-unrel --head rm2 >/dev/null 2>&1 || fail "removing an Unreleased bullet failed"
case_ edit-ver;    sed -i 's/^- old/- older/' CHANGELOG.md; git add -A; git commit -qm c;  expect 1 "version edit without fold"
case_ fold;        "$here/changelog-fold.sh" 1.1.0 >/dev/null; git add -A; git commit -qm c; expect 0 "fold"
echo "changelog tests ok"
