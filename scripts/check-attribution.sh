#!/usr/bin/env bash
# Fail when a commit message or the PR title/body carries AI-tool attribution.
#
#   check-attribution.sh [--base REF] [--head REF] [--event FILE] [--text FILE]...
#
# --base/--head: scan every commit message in merge-base(BASE, HEAD)..HEAD (default origin/main, HEAD).
# --event: a GitHub event payload; its pull_request title and body are scanned.
# --text: scan a file as is (used by the fixtures in scripts/attribution-fixtures).
# With no --event, $GITHUB_EVENT_PATH is used when set. Exit 1 on any hit, 2 on a usage error.
set -euo pipefail

base=origin/main
head=HEAD
event=${GITHUB_EVENT_PATH:-}
texts=()
while [ $# -gt 0 ]; do
  case $1 in
    --base) base=${2:?}; shift 2 ;;
    --head) head=${2:?}; shift 2 ;;
    --event) event=${2:?}; shift 2 ;;
    --text) texts+=("${2:?}"); shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

# One pattern per line, matched case-insensitively against each line of the text.
patterns=(
  # a co-author line naming an AI tool
  '^[[:space:]]*co-authored-by:.*(claude|anthropic|copilot|openai|chatgpt|\bgpt|codex|gemini|cursor|aider|devin|codeium|windsurf|tabnine|\bai\b|\bllm\b)'
  # the "Generated with" footer
  '\bgenerated with\b'
  # vendor noreply addresses
  '@(noreply\.)?(anthropic|openai)\.com'
  'noreply@(anthropic|openai|cursor|codeium|windsurf|aider)\.'
  'copilot[^[:space:]<>]*@users\.noreply\.github\.com'
)
# The only trailer let through: the platform's squash trailer for the maintainer.
allowed='^[[:space:]]*co-authored-by: petko pavlovski <[^<>[:space:]]+@users\.noreply\.github\.com>[[:space:]]*$'

status=0
scan() { # label, text on stdin
  local label=$1 line n=0 pat
  while IFS= read -r line || [ -n "$line" ]; do
    n=$((n + 1))
    if printf '%s\n' "$line" | grep -Eiq "$allowed"; then continue; fi
    for pat in "${patterns[@]}"; do
      if printf '%s\n' "$line" | grep -Eiq -e "$pat"; then
        echo "AI attribution in $label, line $n: $line" >&2
        status=1
        break
      fi
    done
  done
}

for f in ${texts[@]+"${texts[@]}"}; do
  scan "$f" < "$f"
done

if [ -n "$event" ] && [ -f "$event" ]; then
  scan "PR title" < <(jq -r '.pull_request.title // ""' "$event")
  scan "PR body" < <(jq -r '.pull_request.body // ""' "$event")
fi

if [ ${#texts[@]} -eq 0 ]; then
  mb=$(git merge-base "$base" "$head")
  while read -r sha; do
    scan "commit ${sha:0:12}" < <(git log -1 --format=%B "$sha")
  done < <(git rev-list "$mb..$head")
fi

if [ "$status" -ne 0 ]; then
  echo "Remove the attribution from the commit message or PR text (git commit --amend / rebase, edit the PR)." >&2
fi
exit "$status"
