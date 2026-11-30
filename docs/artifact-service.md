# Artifact service

The artifact service is a standalone service for immutable artifact revisions
and releases. It has no authentication or authorization layer. It does not
depend on Operable, Grant, or Exposure.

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
cloud service outage. The archive, artifact bodies, and pending/resolved journals
must all remain available for recovery. Maintain the single-writer requirement
while recovering or replacing an instance.

## Page and Wiki

Page and Wiki keep their own draft, publish, restore, and data rules. Their
existing revision records are not converted into Artifact records. The
standalone service does not change, read, or migrate Page or Wiki data.

An earlier artifact prototype used `operable-storage`. Its artifact data and
pending journals are not migrated automatically. Plan and verify a transfer
before you retire an instance that contains prototype data.
