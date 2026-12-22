#!/usr/bin/env bash
# pipeline_issue.sh <title> <body file>: one open issue per problem, so a failure that repeats
# every half hour sends one mail. New problem: open. Still there: refresh the body in place, which
# notifies nobody. Empty body: close.
set -euo pipefail
title=$1 file=$2 repo=$GITHUB_REPOSITORY
number=$(gh issue list -R "$repo" --state open --author app/github-actions --limit 100 --json number,title |
  jq -r --arg title "$title" 'map(select(.title == $title)) | .[0].number // empty')
if [ ! -s "$file" ]; then
  [ -z "$number" ] || gh issue close "$number" -R "$repo" \
    --comment "הבעיה נפתרה: ${GITHUB_SERVER_URL:-https://github.com}/$repo/actions/runs/$GITHUB_RUN_ID"
elif [ -n "$number" ]; then
  gh issue edit "$number" -R "$repo" --body-file "$file"
else
  gh issue create -R "$repo" --title "$title" --body-file "$file"
fi
