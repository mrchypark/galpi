#!/usr/bin/env sh
set -eu

chart_dir=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd -P)
rendered=$(mktemp)
trap 'rm -f "$rendered"' EXIT

render() {
  helm template galpi "$chart_dir" \
    --set enabled=true \
    --set image.repository=example.com/galpi \
    --set image.tag=test \
    --set artifact.objectSecret=test-object-config \
    --set artifact.objectPrefix=test-artifacts \
    --set rhiza.cluster.enabled=true \
    --set rhiza.cluster.clusterID=test \
    --set rhiza.cluster.existingSecret=test-peers \
    "$@" >"$rendered"
}

render
grep -F 'kind: StatefulSet' "$rendered"
grep -F 'whenUnsatisfiable: DoNotSchedule' "$rendered"
grep -F 'requiredDuringSchedulingIgnoredDuringExecution:' "$rendered"
grep -F 'kind: PodDisruptionBudget' "$rendered"
grep -A12 'kind: PodDisruptionBudget' "$rendered" | grep -F 'minAvailable: 2'

render --set rhiza.cluster.topologySpread.whenUnsatisfiable=ScheduleAnyway
grep -F 'whenUnsatisfiable: ScheduleAnyway' "$rendered"
if grep -F 'requiredDuringSchedulingIgnoredDuringExecution:' "$rendered"; then
  echo 'single-node development mode must not render required pod anti-affinity' >&2
  exit 1
fi
