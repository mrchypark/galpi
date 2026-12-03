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
    "$@" >"$rendered"
}

check_auth_volume() {
  awk '
    /^        - name: drive-auth$/ { in_volume = 1; next }
    in_volume && /^        - name:/ { exit }
    in_volume { print }
  ' "$rendered" | grep -F 'secretName: drive-auth'
  if awk '
    /^        - name: drive-auth$/ { in_volume = 1; next }
    in_volume && /^        - name:/ { exit }
    in_volume { print }
  ' "$rendered" | grep -F 'items:'; then
    echo 'Drive auth Secret must mount as a complete directory' >&2
    exit 1
  fi
}

render
if grep -F 'ARTIFACT_DRIVE_CONFIG' "$rendered"; then
  echo 'Drive must remain disabled when both Drive Secrets are empty' >&2
  exit 1
fi

# Drive is optional even when an existing release has no Drive values.
render --set artifact.drive=null
if grep -F 'ARTIFACT_DRIVE_CONFIG' "$rendered"; then
  echo 'an absent Drive value must preserve native storage' >&2
  exit 1
fi

render --set artifact.drive.configSecret=drive-config \
  --set artifact.drive.authSecret=drive-auth
grep -F 'kind: Deployment' "$rendered"
grep -A1 'name: ARTIFACT_DRIVE_CONFIG' "$rendered" | grep -F '/etc/artifact/drive/drive.json'
grep -F 'mountPath: /etc/artifact/drive' "$rendered"
grep -F 'mountPath: /etc/artifact/goauthy' "$rendered"
grep -F 'secretName: drive-config' "$rendered"
check_auth_volume

render --set rhiza.cluster.enabled=true \
  --set rhiza.cluster.clusterID=test \
  --set rhiza.cluster.existingSecret=test-peers \
  --set artifact.drive.configSecret=drive-config \
  --set artifact.drive.authSecret=drive-auth
grep -F 'kind: StatefulSet' "$rendered"
grep -A1 'name: ARTIFACT_DRIVE_CONFIG' "$rendered" | grep -F '/etc/artifact/drive/drive.json'
grep -F 'mountPath: /etc/artifact/drive' "$rendered"
grep -F 'mountPath: /etc/artifact/goauthy' "$rendered"
check_auth_volume

if helm template galpi "$chart_dir" \
  --set enabled=true \
  --set image.repository=example.com/galpi \
  --set image.tag=test \
  --set artifact.objectSecret=test-object-config \
  --set artifact.objectPrefix=test-artifacts \
  --set artifact.drive.configSecret=drive-config >/dev/null 2>&1; then
  echo 'incomplete Drive configuration must fail' >&2
  exit 1
fi

if helm template galpi "$chart_dir" \
  --set enabled=true \
  --set image.repository=example.com/galpi \
  --set image.tag=test \
  --set artifact.objectSecret=test-object-config \
  --set artifact.objectPrefix=test-artifacts \
  --set artifact.drive.authSecret=drive-auth >/dev/null 2>&1; then
  echo 'incomplete Drive configuration must fail' >&2
  exit 1
fi
