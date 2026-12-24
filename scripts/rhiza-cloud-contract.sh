#!/bin/sh
set -eu
docker_context=${ARTIFACT_TEST_DOCKER_CONTEXT:-$(docker context show)}

performance_output=
case "${1-}" in
  '') ;;
  --performance)
    performance_output=${2:-api-performance-results}
    [ "$#" -le 2 ] || { printf 'usage: %s [--performance [outputdir]]\n' "$0" >&2; exit 2; }
    ;;
  *)
    printf 'usage: %s [--performance [outputdir]]\n' "$0" >&2
    exit 2
    ;;
esac

cd "$(dirname "$0")/.."
. ./scripts/rhiza-cloud-contract-lib.sh
if [ -n "$performance_output" ]; then
  if [ -L "$performance_output" ]; then
    printf 'performance output must not be a symbolic link: %s\n' "$performance_output" >&2
    exit 1
  fi
  if [ -e "$performance_output" ] && [ -n "$(find "$performance_output" -mindepth 1 -print -quit)" ]; then
    printf 'performance output directory is not empty: %s\n' "$performance_output" >&2
    exit 1
  fi
  source_sha=$(git rev-parse HEAD)
  if ! worktree_changes=$(git status --porcelain); then
    printf 'get source worktree state failed\n' >&2
    exit 1
  fi
  source_worktree=clean
  [ -z "$worktree_changes" ] || source_worktree=dirty
  mkdir -p "$performance_output"
  printf 'source_commit=%s\nworktree=%s\n' "$source_sha" "$source_worktree" >"$performance_output/artifact-api-performance-environment.log"
fi
logdir="$(pwd)/.galpi/verification"
mkdir -p "$logdir"
evidence_dir=$logdir
[ -z "$performance_output" ] || evidence_dir=$performance_output
tmp="$(mktemp -d "${TMPDIR:-/tmp}/galpi-cloud-contract.XXXXXXXX")"
runid="$(basename "$tmp")"
label="galpi.cloud-contract.run"
network_id=
s3_id=
gcs_id=
azure_id=
runner_id=
cleanup() {
  status=$?
  trap - EXIT HUP INT TERM
  cleanup_log="$evidence_dir/cloud-contract-$runid-cleanup.log"
  for container in "$runner_id" "$azure_id" "$gcs_id" "$s3_id"; do
    [ -n "$container" ] || continue
    owner=$(docker --context "$docker_context" inspect --format "{{index .Config.Labels \"$label\"}}" "$container" 2>/dev/null) || owner=
    if [ "$owner" != "$runid" ]; then
      printf 'cleanup refused for unverified container %s\n' "$container" >&2
      status=1
      continue
    fi
    volumes=$(docker --context "$docker_context" inspect --format '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}} {{end}}{{end}}' "$container")
    docker --context "$docker_context" logs "$container" >"$evidence_dir/cloud-contract-$runid-$container.log" 2>&1 || :
    if ! docker --context "$docker_context" rm -fv "$container" >/dev/null; then
      printf 'cleanup failed for container %s\n' "$container" >&2
      status=1
    elif docker --context "$docker_context" inspect "$container" >/dev/null 2>&1; then
      printf 'container remains: %s\n' "$container" >&2
      status=1
    else
      printf 'removed container %s\n' "$container" >>"$cleanup_log"
      for volume in $volumes; do
        if docker --context "$docker_context" volume inspect "$volume" >/dev/null 2>&1; then
          printf 'volume remains: %s\n' "$volume" >&2
          status=1
        else
          printf 'removed anonymous volume %s\n' "$volume" >>"$cleanup_log"
        fi
      done
    fi
  done
  if [ -n "$network_id" ]; then
    owner=$(docker --context "$docker_context" network inspect --format "{{index .Labels \"$label\"}}" "$network_id" 2>/dev/null) || owner=
    if [ "$owner" != "$runid" ]; then
      printf 'cleanup refused for unverified network %s\n' "$network_id" >&2
      status=1
    elif ! docker --context "$docker_context" network rm "$network_id" >/dev/null; then
      printf 'cleanup failed for network %s\n' "$network_id" >&2
      status=1
    elif docker --context "$docker_context" network inspect "$network_id" >/dev/null 2>&1; then
      printf 'network remains: %s\n' "$network_id" >&2
      status=1
    else
      printf 'removed network %s\n' "$network_id" >>"$cleanup_log"
    fi
  fi
  if ! rm -rf "$tmp" || [ -e "$tmp" ]; then
    printf 'temporary directory remains: %s\n' "$tmp" >&2
    status=1
  else
    printf 'removed temporary directory %s\n' "$tmp" >>"$cleanup_log"
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

docker_arch=${ARTIFACT_TEST_GOARCH:-$(docker --context "$docker_context" version --format '{{.Server.Arch}}')}
case "$docker_arch" in
  amd64|x86_64) goarch=amd64 ;;
  arm64|aarch64) goarch=arm64 ;;
  *) printf 'unsupported Docker server architecture: %s\n' "$docker_arch" >&2; exit 1 ;;
esac
CGO_ENABLED=0 GOOS=linux GOARCH="$goarch" go test -tags s3,gcs,azure -c -o "$tmp/artifact-contract.test" ./internal/artifact
network_id=$(docker --context "$docker_context" network create --internal --label "$label=$runid" "$runid")
s3_id=$(docker --context "$docker_context" run -d --label "$label=$runid" --network "$network_id" floci/floci@sha256:e0b292df4dc9559b7b1bf4f51bdda4bb8e269276236438cd03cae661260ea8a9)
gcs_id=$(docker --context "$docker_context" run -d --label "$label=$runid" --network "$network_id" floci/floci-gcp@sha256:eae9683d806ceb643bcb36aee97cdb8cad13c3e2959cd053bf40e481994fde12)
azure_id=$(docker --context "$docker_context" run -d --label "$label=$runid" --network "$network_id" floci/floci-az@sha256:530635d603223e120adbf9221a97560cffc6991d65fa0c72d0f79d1097974c89)
metadata="$evidence_dir/cloud-contract-$runid-metadata.log"
{
  docker --context "$docker_context" network inspect --format 'network={{.Id}} internal={{.Internal}} labels={{json .Labels}}' "$network_id"
  [ "$(docker --context "$docker_context" network inspect --format '{{.Internal}}' "$network_id")" = true ]
  for container in "$s3_id" "$gcs_id" "$azure_id"; do
    docker --context "$docker_context" inspect --format 'container={{.Id}} image={{.Config.Image}} network={{.HostConfig.NetworkMode}} portbindings={{json (index .HostConfig "PortBindings")}} ports={{json .NetworkSettings.Ports}} labels={{json .Config.Labels}}' "$container"
    if ! bindings=$(docker --context "$docker_context" inspect --format '{{json (index .HostConfig "PortBindings")}}' "$container"); then
      printf 'inspect published ports for %s\n' "$container" >&2
      exit 1
    fi
    if ! publish_all=$(docker --context "$docker_context" inspect --format '{{json (index .HostConfig "PublishAllPorts")}}' "$container"); then
      printf 'inspect publish-all-ports for %s\n' "$container" >&2
      exit 1
    fi
    rhiza_assert_no_published_ports "$bindings" "$publish_all" || exit 1
    if ! actual_ports=$(docker --context "$docker_context" inspect --format '{{range $port, $bindings := .NetworkSettings.Ports}}{{range $bindings}}{{printf "%s=%s:%s\n" $port .HostIp .HostPort}}{{end}}{{end}}' "$container"); then
      printf 'inspect actual ports for %s\n' "$container" >&2
      exit 1
    fi
    rhiza_assert_no_actual_published_ports "$actual_ports" || exit 1
  done
} >"$metadata"
cat "$metadata"

if [ -n "$performance_output" ]; then
  s3_ip=$(docker --context "$docker_context" inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$s3_id")
  gcs_ip=$(docker --context "$docker_context" inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$gcs_id")
  azure_ip=$(docker --context "$docker_context" inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$azure_id")
  runner_id=$(docker --context "$docker_context" create --label "$label=$runid" --network "$network_id" --entrypoint /tmp/artifact-contract.test -e ARTIFACT_TEST_CLOUD_PROXY=1 -e ARTIFACT_TEST_S3_IP="$s3_ip" -e ARTIFACT_TEST_GCS_IP="$gcs_ip" -e ARTIFACT_TEST_AZURE_IP="$azure_ip" floci/floci@sha256:e0b292df4dc9559b7b1bf4f51bdda4bb8e269276236438cd03cae661260ea8a9 -test.run '^TestArtifactCloudProxy$')
  {
    docker --context "$docker_context" inspect --format 'container={{.Id}} image={{.Config.Image}} network={{.HostConfig.NetworkMode}} portbindings={{json (index .HostConfig "PortBindings")}} ports={{json .NetworkSettings.Ports}} labels={{json .Config.Labels}}' "$runner_id"
    bindings=$(docker --context "$docker_context" inspect --format '{{json (index .HostConfig "PortBindings")}}' "$runner_id")
    publish_all=$(docker --context "$docker_context" inspect --format '{{json (index .HostConfig "PublishAllPorts")}}' "$runner_id")
    rhiza_assert_no_published_ports "$bindings" "$publish_all"
    actual_ports=$(docker --context "$docker_context" inspect --format '{{range $port, $bindings := .NetworkSettings.Ports}}{{range $bindings}}{{printf "%s=%s:%s\n" $port .HostIp .HostPort}}{{end}}{{end}}' "$runner_id")
    rhiza_assert_no_actual_published_ports "$actual_ports"
  } >>"$metadata"
  cat "$metadata"
  docker --context "$docker_context" cp "$tmp/artifact-contract.test" "$runner_id:/tmp/artifact-contract.test"
  docker --context "$docker_context" start "$runner_id" >/dev/null
  actual_ports=$(docker --context "$docker_context" inspect --format '{{range $port, $bindings := .NetworkSettings.Ports}}{{range $bindings}}{{printf "%s=%s:%s\n" $port .HostIp .HostPort}}{{end}}{{end}}' "$runner_id")
  rhiza_assert_no_actual_published_ports "$actual_ports"
  docker --context "$docker_context" inspect --format 'started_runner={{.Id}} ports={{json .NetworkSettings.Ports}}' "$runner_id" >>"$metadata"
  negative_log="$evidence_dir/artifact-api-performance-missing-endpoints.log"
  if docker --context "$docker_context" exec -e ARTIFACT_TEST_CLOUD_CONTRACT=1 -e ARTIFACT_TEST_API_PERFORMANCE=1 "$runner_id" /tmp/artifact-contract.test -test.run '^TestArtifactAPIPerformance$' -test.v >"$negative_log" 2>&1; then
    printf 'API performance missing endpoint check unexpectedly passed\n' >&2
    exit 1
  fi
  if ! grep -q 'endpoint must be explicit loopback HTTP with port' "$negative_log"; then
    cat "$negative_log" >&2
    exit 1
  fi
else
  docker --context "$docker_context" cp "$tmp/artifact-contract.test" "$s3_id:/tmp/artifact-contract.test"
fi
missing_log="$logdir/cloud-contract-$runid-missing-endpoints.log"
if [ -z "$performance_output" ] && docker --context "$docker_context" exec -e ARTIFACT_TEST_CLOUD_CONTRACT=1 "$s3_id" /tmp/artifact-contract.test -test.run '^TestArtifactRecoveryCloudContract$' -test.v >"$missing_log" 2>&1; then
  printf 'missing endpoint check unexpectedly passed\n' >&2
  exit 1
fi
if [ -z "$performance_output" ] && ! grep -q 'endpoint must be loopback HTTP with port' "$missing_log"; then
  cat "$missing_log" >&2
  exit 1
fi
for container in "$s3_id" "$gcs_id" "$azure_id"; do
  attempt=0
  while [ "$attempt" -lt 60 ]; do
    health=$(docker --context "$docker_context" inspect --format '{{.State.Health.Status}}' "$container")
    [ "$health" = healthy ] && break
    [ "$health" != unhealthy ] || { printf 'emulator unhealthy: %s\n' "$container" >&2; exit 1; }
    attempt=$((attempt + 1))
    sleep 1
  done
  [ "$health" = healthy ] || { printf 'emulator not ready: %s\n' "$container" >&2; exit 1; }
done
gcs_ip=$(docker --context "$docker_context" inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$gcs_id")
azure_ip=$(docker --context "$docker_context" inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$azure_id")
if [ -n "$performance_output" ]; then
  health_log="$evidence_dir/cloud-contract-$runid-emulator-health.log"
  for container in "$s3_id" "$gcs_id" "$azure_id"; do
    docker --context "$docker_context" inspect --format 'container={{.Id}} health={{.State.Health.Status}}' "$container"
  done >"$health_log"
  cat "$health_log"
  sleep 1
  go_log="$evidence_dir/artifact-api-performance.log"
  status=0
  docker --context "$docker_context" exec -e ARTIFACT_TEST_CLOUD_CONTRACT=1 -e ARTIFACT_TEST_API_PERFORMANCE=1 -e ARTIFACT_TEST_API_PERF_OUTPUT=/tmp/artifact-api-performance -e ARTIFACT_TEST_SOURCE_SHA="$source_sha" -e GOMAXPROCS=2 -e GOGC=100 -e ARTIFACT_TEST_S3_ENDPOINT=http://127.0.0.1:4566 -e ARTIFACT_TEST_GCS_ENDPOINT=http://127.0.0.1:4588 -e ARTIFACT_TEST_AZURE_ENDPOINT=http://127.0.0.1:4577 "$runner_id" /tmp/artifact-contract.test -test.run '^TestArtifactAPIPerformance$' -test.count=1 -test.timeout=20m -test.v >"$go_log" 2>&1 || status=$?
  cat "$go_log"
  if ! docker --context "$docker_context" cp "$runner_id:/tmp/artifact-api-performance/." "$performance_output"; then
    printf 'copy performance results failed\n' >&2
    status=1
  fi
  if [ ! -f "$performance_output/metadata.json" ] || [ ! -f "$performance_output/samples.jsonl" ]; then
    printf 'performance results are missing metadata.json or samples.jsonl\n' >&2
    status=1
  fi
  exit "$status"
fi
docker --context "$docker_context" exec -d -e ARTIFACT_TEST_CLOUD_PROXY=1 -e ARTIFACT_TEST_GCS_IP="$gcs_ip" -e ARTIFACT_TEST_AZURE_IP="$azure_ip" "$s3_id" /tmp/artifact-contract.test -test.run '^TestArtifactCloudProxy$'
sleep 1
log="$logdir/cloud-contract-$runid-artifact-recovery.log"
status=0
docker --context "$docker_context" exec -e ARTIFACT_TEST_CLOUD_CONTRACT=1 -e ARTIFACT_TEST_S3_ENDPOINT=http://127.0.0.1:4566 -e ARTIFACT_TEST_GCS_ENDPOINT=http://127.0.0.1:4588 -e ARTIFACT_TEST_AZURE_ENDPOINT=http://127.0.0.1:4577 "$s3_id" /tmp/artifact-contract.test -test.run '^(TestBlobHTTPCloudContract|TestBlobDirectSignedCloudContract|TestBlobHTTPLargeCloudContract|TestRevisionStreamingCloudContract|TestRevisionObjectStreamsCloudContract|TestDriveBodiesCloudContract|TestArtifactRecoveryCloudContract|TestArtifactAsyncArchiveGracefulRecovery|TestArtifactRecoveryPendingFaultsCloud|TestRevisionObjectsCloudContractExtra|TestRevisionBodyMetadataCloudContract|TestGenerationUnsubmittedCloudContract|TestSweepObservationStoreCloudContract|TestObjectLifecycleHAConcurrentFailover|TestArtifactRevisionHAQuorumIntegration)$' -test.count=1 -test.v >"$log" 2>&1 || status=$?
cat "$log"
[ "$status" -eq 0 ] || exit "$status"
strict_log="$logdir/cloud-contract-$runid-ha-before-ack.log"
status=0
docker --context "$docker_context" exec -e ARTIFACT_TEST_CLOUD_CONTRACT=1 -e ARTIFACT_TEST_S3_ENDPOINT=http://127.0.0.1:4566 -e RHIZA_OBJSTORE_DURABILITY=before-ack "$s3_id" /tmp/artifact-contract.test -test.run '^TestArtifactRevisionHAQuorumIntegration$' -test.count=1 -test.v >"$strict_log" 2>&1 || status=$?
cat "$strict_log"
[ "$status" -eq 0 ] || exit "$status"
crash_log="$logdir/cloud-contract-$runid-sigkill-recovery.log"
status=0
docker --context "$docker_context" exec -e GALPI_TEST_REAL_S3_ENDPOINT=http://127.0.0.1:4566 -e GALPI_TEST_REAL_S3_ACCESS_KEY=test -e GALPI_TEST_REAL_S3_SECRET_KEY=test "$s3_id" /tmp/artifact-contract.test -test.run '^(TestArtifactRealS3Recovery|TestBlobDirectS3Contract)$' -test.count=1 -test.v >"$crash_log" 2>&1 || status=$?
cat "$crash_log"
[ "$status" -eq 0 ] || exit "$status"
exit "$status"
