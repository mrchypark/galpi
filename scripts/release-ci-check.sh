#!/bin/sh
set -eu

repository=${1:?repository is required}
commit=${2:?commit is required}
if [ -n "${GALPI_RELEASE_CI_FIXTURE:-}" ]; then
  payload=$(cat "$GALPI_RELEASE_CI_FIXTURE")
else
  payload=$(gh api "repos/$repository/actions/workflows/ci.yml/runs?event=push&branch=main&head_sha=$commit&status=completed&per_page=100")
fi
printf '%s' "$payload" | jq -e --arg commit "$commit" '
  any(.workflow_runs[]?;
    .head_sha == $commit and .event == "push" and .head_branch == "main" and
    .status == "completed" and .conclusion == "success")
' >/dev/null
