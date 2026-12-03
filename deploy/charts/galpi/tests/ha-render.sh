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
grep -A1 'name: ARTIFACT_REVISION_MAX_BYTES' "$rendered" | grep -F '"3145728"'
grep -A1 'name: ARTIFACT_BLOB_MAX_BYTES' "$rendered" | grep -F '"268435456"'
grep -F 'sizeLimit: "2Gi"' "$rendered"
grep -A1 'name: ARTIFACT_REVISION_UPLOAD_TIMEOUT' "$rendered" | grep -F '"30m"'
grep -A1 'name: ARTIFACT_REVISION_UPLOAD_CONCURRENCY' "$rendered" | grep -F '"1"'
grep -A1 'name: ARTIFACT_BLOB_CACHE_BYTES' "$rendered" | grep -F '"0"'

render --set rhiza.cluster.topologySpread.whenUnsatisfiable=ScheduleAnyway --set rhiza.cluster.enableReconfiguration=true \
  --set artifact.revisionMaxBytes=4194304 --set artifact.blobMaxBytes=536870912 \
  --set artifact.tempStorageSize=3Gi
grep -F 'whenUnsatisfiable: ScheduleAnyway' "$rendered"
grep -A1 'name: RHIZA_ENABLE_RECONFIGURATION' "$rendered" | grep -F '"true"'
grep -A1 'name: ARTIFACT_REVISION_MAX_BYTES' "$rendered" | grep -F '"4194304"'
grep -A1 'name: ARTIFACT_BLOB_MAX_BYTES' "$rendered" | grep -F '"536870912"'
grep -F 'sizeLimit: "3Gi"' "$rendered"
if grep -F 'requiredDuringSchedulingIgnoredDuringExecution:' "$rendered"; then
  echo 'single-node development mode must not render required pod anti-affinity' >&2
  exit 1
fi
