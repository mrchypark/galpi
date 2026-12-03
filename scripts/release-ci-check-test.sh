#!/bin/sh
set -eu

tmp=$(mktemp -d "${TMPDIR:-/tmp}/galpi-release-ci.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT HUP INT TERM
check() {
  name=$1 result=$2 payload=$3
  fixture="$tmp/$name.json"
  printf '%s\n' "$payload" >"$fixture"
  if GALPI_RELEASE_CI_FIXTURE="$fixture" sh ./scripts/release-ci-check.sh mrchypark/galpi deadbeef >/dev/null 2>&1; then actual=success; else actual=failure; fi
  [ "$actual" = "$result" ] || { printf '%s: got %s, want %s\n' "$name" "$actual" "$result" >&2; exit 1; }
}
check success success '{"workflow_runs":[{"head_sha":"deadbeef","event":"push","head_branch":"main","status":"completed","conclusion":"success"}]}'
check failure failure '{"workflow_runs":[{"head_sha":"deadbeef","event":"push","head_branch":"main","status":"completed","conclusion":"failure"}]}'
check pending failure '{"workflow_runs":[{"head_sha":"deadbeef","event":"push","head_branch":"main","status":"in_progress","conclusion":null}]}'
check wrong-sha failure '{"workflow_runs":[{"head_sha":"other","event":"push","head_branch":"main","status":"completed","conclusion":"success"}]}'
