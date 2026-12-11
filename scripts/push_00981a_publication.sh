#!/usr/bin/env bash
# Retry once only when the competing commits changed legacy price output alone.
set -euo pipefail
ref=${1:?expected full branch ref}
[[ $ref == refs/heads/* ]]
git check-ref-format "$ref"
base=$(git rev-parse HEAD^)
if git push origin "HEAD:$ref"; then
  exit 0
fi

git fetch --no-tags origin "$ref"
tip=$(git rev-parse FETCH_HEAD)
# Fail closed for unchanged/rewritten history and ambiguous push outcomes.
[[ $tip != "$base" ]]
git merge-base --is-ancestor "$base" "$tip"
if git merge-base --is-ancestor HEAD "$tip"; then
  echo 'Initial push may have succeeded; reconcile manually.' >&2
  exit 1
fi

[[ -z $(git rev-list --merges "$base..$tip") ]]
changes=$(git log --format= --name-only --no-renames "$base..$tip" | sort -u | awk 'NF')
[[ -n $changes ]]
while IFS= read -r path; do
  if [[ ! $path =~ ^data/[^/]+_with_price\.csv$ ]]; then
    echo 'Concurrent non-price change; refusing to retry publication.' >&2
    exit 1
  fi
done <<< "$changes"
old=$(git rev-parse HEAD)
git rebase --onto "$tip" "$base"
# Only accept one replayed commit with the exact same patch; never force-push.
[[ $(git rev-parse HEAD^) == "$tip" ]]
[[ $(git diff --raw --no-abbrev --no-renames "$base" "$old") == "$(git diff --raw --no-abbrev --no-renames "$tip" HEAD)" ]]
git push origin "HEAD:$ref"
