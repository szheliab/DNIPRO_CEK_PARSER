#!/usr/bin/env bash
# Commit the regenerated out/ files and push them to a branch.
#
# Usage: push_schedule_update.sh <branch> <commit message>
#
# The push is rejected when the branch moved after this run checked it out:
# - the weekly history squash replaced the history but kept the files: the commit is
#   rebuilt on top of the new history and pushed again;
# - the branch got new files (another update run, a merge): this run leaves publishing
#   to the next one, which starts from the new state.
set -euo pipefail

branch="${1:?branch name required}"
message="${2:?commit message required}"

git add out/
if git diff --staged --quiet; then
  echo "No changes to commit"
  exit 0
fi

base=$(git rev-parse HEAD)
git commit -q -m "$message"
if git push origin "HEAD:refs/heads/$branch"; then
  exit 0
fi

git fetch -q --depth=1 origin "refs/heads/$branch"
tip=$(git rev-parse FETCH_HEAD)
if [ "$tip" = "$base" ]; then
  echo "Push failed although $branch did not move" >&2
  exit 1
fi
if [ "$(git rev-parse "$tip^{tree}")" != "$(git rev-parse "$base^{tree}")" ]; then
  echo "::warning::$branch changed while this run was working; the next run publishes the update"
  exit 0
fi

echo "$branch got a new history with the same files (history squash); committing on top of it"
git reset -q --mixed "$tip"
git add out/
git commit -q -m "$message"
git push origin "HEAD:refs/heads/$branch"
