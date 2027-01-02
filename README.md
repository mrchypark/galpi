# Galpi

Galpi is a standalone service for immutable artifact revisions and immutable
release manifests.

The service has no authentication or authorization layer. Clients call its API
directly. `workspace` and `collection` name an artifact namespace. They do not
grant access. Deploy Galpi only on a network that is appropriate for its data.

## Artifacts, releases, and rollback

An artifact write creates an immutable revision. Send an empty `parent` for
the first revision. Later writes must send the current head revision. An
`operation` ID is idempotent only for the same retry.

A release is an immutable manifest of artifact names and exact revision IDs.
Create releases with `POST /releases`. Activate a release with `PUT /active`.
The first activation uses generation `0`. Each successful activation increments
the generation. To roll back, activate an earlier release with the current
generation and a new operation ID. The generation prevents stale updates,
including after a rollback.

API root:

```text
/api/v1/artifact/workspaces/{workspace}/collections/{collection}
```

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/api/v1/artifact/workspaces/{workspace}/collections` | List explicitly registered collections in a workspace. |
| `PUT` / `GET` | *(collection root)* | Register/configure a collection (`{"blob_enabled": true\|false}`) or read its configuration. Unregistered collections default to `blob_enabled: false`. |
| `POST` / `GET` | `/blobs`, `/blobs/{sha256}`, `/blobs/{sha256}/download-url`, `/blobs/uploads...` | Collection-scoped raw blob upload/download (requires `blob_enabled: true`; returns `409` otherwise). |
| `PUT` | `/artifacts/{name}` | Write JSON metadata and a binary body as `multipart/form-data`, or commit a verified `blob_hash` reference as `application/json` (requires `blob_enabled: true`). |
| `GET` | `/artifacts`, `/artifacts/{name}/head`, `/artifacts/{name}/versions` | List artifacts or read revision metadata. |
| `GET` | `/artifacts/{name}/revisions/{revision}` | Read an artifact body. |
| `POST` / `GET` | `/releases`, `/releases/{id}` | Create, list, or read immutable releases. |
| `GET` / `PUT` | `/active` | Read or change the active release. |
| `GET` | `/history` | List successful activations, including rollbacks. |

List and history requests support `cursor` and `limit`.

## Storage and safe deployment

Galpi stores immutable artifact bodies in object storage. It stores revision
metadata, release manifests, active state, and activation history in Rhiza.
Set these required environment variables:

```text
ARTIFACT_LISTEN
ARTIFACT_RHIZA_DIR
ARTIFACT_RHIZA_OBJECT_CONFIG
ARTIFACT_OBJECT_PREFIX
```

The Rhiza object configuration selects the object-storage provider. Galpi has
S3, GCS, and Azure storage implementations. Keep `ARTIFACT_OBJECT_PREFIX`
separate from the Rhiza archive prefix. The prefix also contains recovery
records. Do not remove those records independently.

Galpi can instead store immutable artifact revision and blob bodies in Google
Drive. The Rhiza archive and `ARTIFACT_OBJECT_PREFIX` remain the source for
metadata, journals, cleanup safety, and permanent Drive ID mappings. Configure
this optional backend with `ARTIFACT_DRIVE_CONFIG`; see
[Google Drive bodies](docs/google-drive.md). The public Galpi API remains
unauthenticated.

Large blobs use upload sessions with direct S3, GCS, or Azure signed URLs and
a gateway part fallback. See
[Large blob transfers](docs/artifact-service.md#large-blob-transfers).

Automatic cleanup and its recovery limits are described in
[Automatic cleanup and recovery limits](docs/automatic-cleanup.md).

`RHIZA_OBJSTORE_DURABILITY` defaults to `async`; set it to `before-ack` to wait
for the Rhiza archive before acknowledging a write. With `async`, loss of the
local Rhiza data before its archive catches up can lose acknowledged metadata
and retry records. Use `before-ack` when those records must survive that loss.

The default local mode requires one writer for an artifact namespace. An
unresolved mutation can keep readiness failing until Rhiza verifies it.

An example single-pod Deployment and Service manifest is in
`deploy/local-example.yaml` (using one replica with a `Recreate` strategy,
`/healthz`, and `/readyz` probes). `GET /metrics` exposes request and error
counts, request and startup duration, and journal receipt and pending outbox
counts in Prometheus text format. Probe and metrics requests are excluded.
`galpi_metadata_stats_up` reports whether the metadata counts were read
successfully.

### Rhiza Core v0.57.1 and operator-managed deployments

Use fresh local directories and archive prefixes for new clusters.
For native LiveBlueGreen, use the matching Core and operator revisions in the deployment guide.

Direct local single-pod deployments use `deploy/local-example.yaml`.
Operator-managed HA deployments and embedded guarded recovery use the
manifests and guide in
[Operator-managed embedded Galpi](deploy/operator-embedded/README.md).

## Build and test

From the module root:

```sh
go test -tags s3,gcs,azure ./...
docker build -f deploy/dev/galpi.Dockerfile -t galpi:local .
```

Run the isolated storage recovery contract with:

```sh
./scripts/rhiza-cloud-contract.sh
```

The contract exercises S3, GCS, and Azure emulators through their storage
adapters. It checks recovery of bodies, releases, activation generation,
rollback history, idempotent retries, and later writes. It does not establish
parity with production cloud services. The harness also runs three-voter
quorum/failover checks and a separate S3 SIGKILL recovery scenario.

## Release

Push a `vMAJOR.MINOR.PATCH` tag only after the exact commit has passed the `main`
push CI workflow, including all three storage providers. The release workflow
checks that result before it builds `linux/amd64` and
`linux/arm64`, pushes `ghcr.io/mrchypark/galpi:vMAJOR.MINOR.PATCH`, and creates
a GitHub Release. To retry publication without moving an existing tag, run
`gh workflow run release.yml --ref main -f tag=vMAJOR.MINOR.PATCH`. The retry
uses the same ancestry and exact-commit CI checks. It does not publish a `latest`
tag or support prereleases.

For example, tag the current clean commit and push the tag:

```sh
git status --short
git tag -a v0.5.0 -m "Release v0.5.0"
git push origin v0.5.0
```

Pull the release image with:

```sh
docker pull ghcr.io/mrchypark/galpi:v0.5.0
```

Configure package visibility in GitHub Packages. The release workflow does not
make the package public.

## Repository paths

- `cmd/galpi`: service command.
- `internal/artifact`: API, revisions, releases, and runtime storage.
- `deploy/dev/galpi.Dockerfile`: container build.
- `deploy/local-example.yaml`: example single-pod direct local manifest.
- `deploy/operator-embedded`: operator-managed HA and guarded recovery manifests.
- `docs/artifact-service.md`: detailed service and recovery documentation.
- `docs/performance-0.4.0.md`: allocation measurements and benchmark scope.
- `docs/api-performance.md`: full HTTP, HA Rhiza, and three-provider performance CI.
- `scripts/rhiza-cloud-contract.sh`: isolated multi-provider recovery check.
