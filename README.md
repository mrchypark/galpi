# Galpi

Galpi is a standalone service for immutable artifact revisions and immutable
release manifests. It does not depend on Operable, Grant, or Exposure.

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
| `PUT` | `/artifacts/{name}` | Write an artifact revision using a JSON request. |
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

Run one local Rhiza node and one writer replica for an artifact namespace. Do
not run concurrent writers during normal operation, recovery, or replacement.
An unresolved mutation can keep the readiness check failing until Rhiza
verifies it.

The Helm chart is in `deploy/charts/galpi`. It is disabled by default and uses
one replica with a `Recreate` deployment strategy. Set `enabled`, an image
repository and tag, an object-config Secret, and a non-overlapping object
prefix before deployment. A ConfigMap can be used when the configuration has
no credentials. The chart exposes `/healthz` and `/readyz` probes.

## Build and test

From the module root:

```sh
go test ./...
docker build -f deploy/dev/galpi.Dockerfile -t galpi:local .
```

Run the isolated storage recovery contract with:

```sh
./scripts/rhiza-cloud-contract.sh
```

The contract exercises S3, GCS, and Azure emulators through their storage
adapters. It checks recovery of bodies, releases, activation generation,
rollback history, idempotent retries, and later writes. It does not establish
parity with cloud services or recovery from a process killed during a write.

## Release

Push a `vMAJOR.MINOR.PATCH` tag for a commit already included in `main`. After its tests
and builds succeed, the release workflow builds `linux/amd64` and
`linux/arm64`, pushes `ghcr.io/mrchypark/galpi:vMAJOR.MINOR.PATCH`, and creates
a GitHub Release. It does not publish a `latest` tag or support prereleases.

For example, tag the current clean commit and push the tag:

```sh
git status --short
git tag -a v0.1.0 -m "Release v0.1.0"
git push origin v0.1.0
```

Pull the release image with:

```sh
docker pull ghcr.io/mrchypark/galpi:v0.1.0
```

Configure package visibility in GitHub Packages. The release workflow does not
make the package public.

## Repository paths

- `cmd/galpi`: service command.
- `internal/artifact`: API, revisions, releases, and runtime storage.
- `deploy/dev/galpi.Dockerfile`: container build.
- `deploy/charts/galpi`: Helm deployment chart.
- `docs/artifact-service.md`: detailed service and recovery documentation.
- `scripts/rhiza-cloud-contract.sh`: isolated multi-provider recovery check.
