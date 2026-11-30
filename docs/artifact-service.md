# Artifact service

The artifact service is a standalone service for immutable artifact revisions
and releases. It has no authentication or authorization layer.

Clients call the API directly. `workspace` and `collection` identify an
artifact namespace. They do not provide access control. Put the service on a
network that is appropriate for the data it stores.

A release is an immutable list of artifact names and exact revision IDs. Activate
a release with the current activation generation. Each successful activation
increments the generation. Activate an earlier release with the current generation
to roll back. The operation ID identifies the activation request. Reuse it only
for an identical retry. The generation prevents stale updates, including after
rollback.

## API

The API root is `/api/v1/artifact/workspaces/{workspace}/collections/{collection}`:

- `PUT /artifacts/{name}` writes JSON with `parent`, `operation`, and
  base64-encoded `body`. Use an empty `parent` for the first revision and the
  current head thereafter. Reuse an `operation` only for the same retry.
- `GET /artifacts`, `/artifacts/{name}/head`, `/artifacts/{name}/versions`, and
  `/artifacts/{name}/revisions/{revision}` list or read artifacts and revisions.
- `POST /releases` creates a release with an `id` and `references`. Each
  reference contains an artifact `name` and exact `revision` ID.
- `GET /releases` lists immutable release IDs, including releases that were never active. It accepts `cursor` and `limit`.
  `GET /releases/{id}` reads a manifest. `GET /active` reads the active release.
- `PUT /active` sends `{ "release_id": "release-id", "expected_generation": 0, "operation": "unique-id" }`.
  Use generation zero for the first activation. Later requests use the returned generation.
- `GET /history` lists activation history. List and history endpoints accept `cursor` and `limit`.

## Persistence and recovery

The service stores immutable artifact bodies in object storage. It stores
revision metadata, release manifests, active-release state, and activation
history in Rhiza. Run the `galpi` binary with `ARTIFACT_LISTEN`,
`ARTIFACT_RHIZA_DIR`, `ARTIFACT_RHIZA_OBJECT_CONFIG`, and
`ARTIFACT_OBJECT_PREFIX`.

The object configuration defines the Rhiza archive. The artifact prefix holds
artifact bodies plus durable pending and resolved records. It must not overlap
the Rhiza archive prefix.

Rhiza uses before-ack object-store durability. The artifact prefix also holds
pending and resolved records for recovery. An unresolved mutation can prevent
readiness until Rhiza verifies it. Do not remove these records independently.

The service supports one local Rhiza node and one writer replica. Do not run
concurrent writers against the same artifact namespace. Keep this constraint
during recovery and replacement.

Completed journal intents are reduced to durable request digests in Rhiza after
their outcomes are confirmed. Pending and resolved object pairs are then removed;
interrupted cleanup resumes at startup. The digests remain to preserve request
idempotency, so they grow with the number of completed requests. The first
startup after an upgrade scans existing legacy journals once; a large backlog
can make this startup slow. If using the Helm chart, set its startup probe
window to accommodate the migration.

After journal compaction starts, Galpi v0.1.0 cannot safely reopen the same
storage. A format fence makes the older binary fail at startup rather than ignore
the compact receipts. Back up both the Rhiza archive and artifact prefix before
upgrading; roll back the binary only together with a consistent pre-upgrade backup.

## Build and test

From the module root, run `go test ./...` for the unit tests. Build the image
with `docker build -f deploy/dev/galpi.Dockerfile -t galpi:local .`.

## Recovery verification

From the module root, run `./scripts/rhiza-cloud-contract.sh` to test the Rhiza archive, revision
objects, and artifact recovery against isolated S3, GCS, and Azure emulators.
The artifact recovery test removes only its disposable local Rhiza data directory.
It then opens the service stores again using the same object-store configuration.
It verifies historical bodies, release manifests, active generation, rollback
history, idempotent retries, and new writes after recovery. It also simulates a
lost activation response after the write commits.

The cloud recovery test closes the stores before simulating local data loss. It
does not establish recovery from a process killed during a write or from a real
cloud service outage.

For a real S3-compatible test service, `TestArtifactRealS3Recovery` creates and
removes a uniquely named disposable bucket. Set `GALPI_TEST_REAL_S3_ENDPOINT` to
an explicit loopback HTTP endpoint and provide test credentials through
`GALPI_TEST_REAL_S3_ACCESS_KEY` and `GALPI_TEST_REAL_S3_SECRET_KEY` in the test
process environment. The test sends SIGKILL after a durable release intent and
after pending-object deletion, removes only its own local test directory, and
checks recovery. Set `GALPI_TEST_OLD_BINARY` to a local v0.1.0 binary to verify
the downgrade fence against the old implementation.

The archive, artifact bodies, and pending/resolved journals must all remain
available for recovery. Maintain the single-writer requirement
while recovering or replacing an instance.
