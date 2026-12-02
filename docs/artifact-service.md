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
  Optional `actor` and `action` fields record caller-provided history; they are
  not authentication. The decoded body limit defaults to 3 MiB. Requests that
  exceed it receive HTTP 413.
- `GET /artifacts`, `/artifacts/{name}/head`, `/artifacts/{name}/versions`, and
  `/artifacts/{name}/revisions/{revision}` list or read artifacts and revisions.
  `GET /artifacts/{name}?operation={operation}` finds an operation for retries.
- `POST /releases` creates a release with an `id` and `references`. Each
  reference contains an artifact `name` and exact `revision` ID.
- `GET /releases` lists immutable release IDs, including releases that were never active. It accepts `cursor` and `limit`.
  `GET /releases/{id}` reads a manifest. `GET /active` reads the active release.
- `PUT /active` sends `{ "release_id": "release-id", "expected_generation": 0, "operation": "unique-id" }`.
  Use generation zero for the first activation. Later requests use the returned generation.
- `GET /history` lists activation history. List and history endpoints accept `cursor` and `limit`.

Raw binary content uses `POST /api/v1/blobs/workspaces/{workspace}` with the
bytes as the request body. The response identifies the content by SHA-256.
`GET /api/v1/blobs/workspaces/{workspace}/{sha256}` reads it and supports byte
ranges. Blobs are immutable and scoped by workspace; this scope is not access
control. The service does not automatically delete blobs.

Set `ARTIFACT_REVISION_MAX_BYTES` and `ARTIFACT_BLOB_MAX_BYTES` to configure
the maximum decoded revision and uploaded blob sizes in bytes. Defaults are
3 MiB and 256 MiB. Each accepts an integer from 1 to 1 GiB. Lowering the blob
upload limit does not prevent reads of blobs already stored within the 1 GiB
maximum. Lowering the revision upload limit also preserves reads of previously
stored revisions up to the 1 GiB maximum.

Blob transfers stage data on local temporary storage. The service allows two
concurrent transfers and verifies a whole blob before serving it, even for a
range request. Reserve at least twice the maximum existing blob size for the
temporary directory. The Helm chart defaults to 2 GiB and exposes
`artifact.tempStorageSize`; increase it when needed. Uploads have a 30-minute
read deadline.

## Persistence and recovery

The service stores immutable artifact bodies in object storage. It stores
revision metadata, release manifests, active-release state, and activation
history in Rhiza. Run the `galpi` binary with `ARTIFACT_LISTEN`,
`ARTIFACT_RHIZA_DIR`, `ARTIFACT_RHIZA_OBJECT_CONFIG`, and
`ARTIFACT_OBJECT_PREFIX`.

The object configuration defines the Rhiza archive. The artifact prefix holds
artifact bodies plus durable pending and resolved records. It must not overlap
the Rhiza archive prefix.

Rhiza archive durability defaults to `async`. Set `RHIZA_OBJSTORE_DURABILITY`
to `before-ack` to wait for the archive before acknowledging mutations. In
`async` mode, losing the Rhiza local data before archive synchronization may
lose acknowledged metadata and retry records. Indefinite retry guarantees apply
only to state that survives that loss. The artifact prefix also holds
pending and resolved records for recovery. An unresolved mutation can prevent
readiness until Rhiza verifies it. Do not remove these records independently.

Local mode supports one Rhiza node and one writer. Cluster mode uses three
Rhiza voters and linearizable reads. It has an isolated S3 emulator quorum
test; cross-node crash recovery and migration from Local mode are not yet
verified. Do not point Local and cluster deployments at the same archive or
content prefix. A local-to-cluster data migration is not yet implemented.

Completed journal intents are reduced to durable request digests in Rhiza after
their outcomes are confirmed. Pending and resolved object pairs are then removed;
interrupted cleanup resumes at startup. The digests remain to preserve request
idempotency, so they grow with the number of completed requests. The first
startup after an upgrade scans existing legacy journals once; a large backlog
can make this startup slow. If using the Helm chart, set its startup probe
window to accommodate the migration.

Request IDs and the records needed to prove their outcomes have no expiry.
Do not prune them by age or during backup, migration, or garbage collection.
Monitor `galpi_journal_receipts` and provision storage for continued growth.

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

The same script starts three embedded Rhiza voters against isolated Floci S3.
It checks concurrent writes and retries, cross-node release rollback, a
one-voter failure, loss of quorum, and recovery after a voter restarts. The
normal `go test ./...` run skips this test without the isolated endpoint.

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

## Backup and restore

Rhiza continuously archives its own metadata when object storage is configured.
In Local mode Rhiza can restore a missing data directory from its configured
archive. HA recovery follows Rhiza's quorum and disaster-recovery procedures;
an archive by itself does not authorize a replacement quorum. With `async`,
acknowledged changes not yet archived can be lost. `before-ack` is available
when remote durability is required before acknowledging writes.

Artifact bodies are stored separately. The new generation collector writes a
protection record before a body can be committed to Rhiza. The writer
and collector compete to create the same record: a collection claim prevents a
delayed writer from publishing that body. Keep the entire artifact prefix,
including these records, with every retained recovery point. Never delete the
records independently. The collector retains legacy bodies and protected bodies.
The original writer can retire protection when it proves that it never submitted
the Rhiza request, or when it receives a definitive rejection or verifies a
no-op and fences the lifecycle. Uncertain outcomes remain protected. It
collects eligible new-format bodies after their upload generation expires and
their observation has aged for at least six hours.
Whole-generation disaster recovery must fence the old writers and resolve their
in-flight requests before restoring Rhiza, as required by Rhiza's recovery
procedure. A timeout alone does not prove a request can no longer arrive.
This conservative rule supports both archive durability modes; it does not
reclaim every abandoned upload. Record the Galpi image digest, deployment
values, object-store configuration, and recoverable credentials in a protected
secret store.

For an additional offline copy to independent storage, stop client writes and wait for all Galpi
processes to stop. Copy both the Rhiza archive prefix and the entire artifact
prefix, including pending and resolved journals. Record the keys, sizes, and
checksums. Read the copy back and compare it with the stopped source before
resuming writes. Do not copy one prefix while another process can mutate it.

Restore both prefixes from the same backup into isolated storage. In local
mode, start the same Galpi version with the restored configuration and a new
local data directory. Check historical bodies, release manifests, active
generation, rollback history, idempotent retries, and a new write before using
the restore. For cluster mode, preserve each voter's identity and follow
Rhiza's quorum recovery procedure; an object archive alone does not replace a
lost quorum or permit starting an old voter with a new empty directory.

Rhiza Local archives use a different format from the sealed HA archives
accepted by Rhiza's generation-fork API. Do not pass a Local archive to that
API or relabel it as an HA archive.

The chart does not schedule that additional offline copy. Monitor Rhiza archive
health and periodically verify recovery with the matching artifact bodies.
