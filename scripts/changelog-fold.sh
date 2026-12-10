#!/usr/bin/env bash
# Fold changelog.d/*.md into a new version section of CHANGELOG.md, then delete the fragments.
#
#   changelog-fold.sh X.Y.Z [--date YYYY-MM-DD] [--dir changelog.d] [--changelog CHANGELOG.md]
#
# The section "## X.Y.Z - DATE" (date defaults to today, UTC) goes directly above the newest
# version heading, holding every fragment's lines in file name order (the README is not a
# fragment). The Unreleased heading and its pointer stay. Fails, changing nothing, if there is no
# fragment, the version already has a section, or a fragment line is not a "- " bullet.
set -euo pipefail

version=${1:?usage: changelog-fold.sh X.Y.Z [--date D] [--dir DIR] [--changelog FILE]}
shift
date=$(date -u +%F)
dir=changelog.d
file=CHANGELOG.md
while [ $# -gt 0 ]; do
  case $1 in
    --date) date=${2:?}; shift 2 ;;
    --dir) dir=${2:?}; shift 2 ;;
    --changelog) file=${2:?}; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

printf '%s' "$version" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$' \
  || { echo "'$version' is not X.Y.Z" >&2; exit 2; }
if grep -Eq "^## $(printf '%s' "$version" | sed 's/\./\\./g')( |$)" "$file"; then
  echo "$file already has a section for $version" >&2; exit 1
fi

frags=()
while IFS= read -r f; do frags+=("$f"); done < <(
  LC_ALL=C find "$dir" -maxdepth 1 -type f -name '*.md' ! -name README.md | LC_ALL=C sort)
[ ${#frags[@]} -gt 0 ] || { echo "no fragments in $dir" >&2; exit 1; }

body=$(mktemp)
trap 'rm -f "$body" "$body.out"' EXIT
for f in "${frags[@]}"; do
  if grep -vq '^- ' "$f"; then
    echo "$f: every line must be a '- ' bullet" >&2; exit 1
  fi
  cat "$f" >> "$body"
  [ -z "$(tail -c1 "$f")" ] || echo >> "$body"
done

# Insert above the first version heading ("## <digit>"); the section ends with a blank line.
awk -v v="$version" -v d="$date" -v body="$body" '
  !done && /^## [0-9]/ {
    print "## " v " - " d; print ""
    while ((getline line < body) > 0) print line
    print ""; done = 1
  }
  { print }
  END { if (!done) exit 1 }
' "$file" > "$body.out" || { echo "no version heading in $file to insert above" >&2; exit 1; }
cat "$body.out" > "$file"
rm -f "${frags[@]}"
echo "folded ${#frags[@]} fragment(s) into $file as $version - $date"
