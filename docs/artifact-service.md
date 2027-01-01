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

- `PUT /artifacts/{name}` accepts `multipart/form-data` with exactly two parts,
  in order: `metadata` with `Content-Type: application/json`, then `body` with
  `Content-Type: application/octet-stream`. Metadata contains `parent`,
  `operation`, and optional `actor` and `action`. The binary body is not base64.
  Use an empty `parent` for the first revision and the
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

### Large blob transfers

For blobs above the gateway request limit, use the upload session API:

- `POST /api/v1/blobs/workspaces/{workspace}/uploads/init` with
  `{"sha256":"...","size":N,"part_size":N,"mode":"auto"}` creates a
  session. `mode` is `auto`, `direct`, or `proxy`. The response lists part URLs
  with matching `ETag` headers when direct storage URLs are available, or
  gateway part URLs for the proxy fallback. The response also reports
  `part_size`, `parts`, `direct`, `expires_at`, and `existing`.
- `PUT` each part URL with exactly the part bytes. Gateway part uploads return
  `204 No Content` and an `ETag` with the part SHA-256.
- `POST /api/v1/blobs/workspaces/{workspace}/uploads/{upload_id}/complete` with
  `{"sha256":"...","parts":[{"number":1,"etag":"..."}]}` commits the blob.
  Direct S3 multipart uploads require every part number and ETag. GCS and
  Azure use a single signed `PUT`. Complete verifies the declared SHA-256 and
  size, writes the receipt, and returns `201 Created`, or `200 OK` when the
  immutable blob already exists. Complete request JSON is limited to 2 MiB so
  S3 multipart uploads can report many part ETags. Completion reads the staged
  object to verify its SHA-256, so multi-terabyte completion takes time and
  needs a client timeout sized for a full read.
- `DELETE /api/v1/blobs/workspaces/{workspace}/uploads/{upload_id}` aborts the
  session and removes proxy parts or the storage multipart upload.
- `GET /api/v1/blobs/workspaces/{workspace}/{sha256}/download-url` returns
  `{"url":"...","expires_at":"...","size":N}` when the storage provider can
  sign a download URL. Otherwise it returns `501 Not Implemented` and clients
  use the ranged read endpoint.

S3-compatible storage uses SigV4 multipart upload URLs. Set
`ARTIFACT_BLOB_S3_PUBLIC_ENDPOINT` to the browser-reachable origin, for example
`https://s3.dev.example.com`, when Galpi talks to an internal service address.
Signing with the internal host causes `SignatureDoesNotMatch` at the browser.
GCS and Azure use a single signed upload URL up to 5 GB; larger objects use the
gateway part fallback. GCS signing requires credentials with a private key or a
signing function. Azure direct URLs require an account key. Without those
credentials, `auto` mode uses gateway part uploads. GCS signed uploads include
`ifGenerationMatch=0` so a signed PUT cannot replace an existing blob.

Direct S3 sessions use at most 1,024 parts. The generic proxy fallback uses
parts of at most 256 MiB and at most 10,000 parts, so its maximum object size is
about 2.44 TiB. The Drive resumable relay is the exception: it allows up to
20,000 parts and a 5 TB provider limit. Other objects above 2.44 TiB need an
available direct S3 path or a larger part contract.

Google Drive body storage uses the gateway part fallback and does not expose
direct signed URLs. For uploads above 256 MiB, Galpi starts a Drive resumable
upload session and forwards each gateway part to that session. This avoids
storing and reassembling proxy parts in object storage. Drive accepts files up
to 5 TB; Galpi applies the 5 TB provider limit and allows up to 20,000 parts of
at most 256 MiB.

Drive also supports a one-time single-request capability. Send
`{"sha256":"...","size":N,"mode":"single"}` to `uploads/init`. The response
contains `single: true` and a relative `single_url`. The client sends one `PUT`
with that exact `Content-Length` to `single_url`
(`/api/v1/blobs/capabilities/{token}`). Galpi consumes the capability,
streams the request body to the Drive resumable session in bounded chunks, and
returns `201 Created` only after the SHA-256 and size match. The capability is
one-time; a failed or interrupted attempt needs a new `init`. A dedicated
ingress should route only the capability path to Galpi. Treat the capability
URL as a bearer credential, keep it out of shared logs, and do not expose it on
the public API ingress.

Browsers that upload or download directly need bucket CORS rules for `PUT`,
`GET`, and `HEAD`, including the `ETag` response header. For S3-compatible
gateways, expose `ETag` with `Access-Control-Expose-Headers: ETag` so multipart
completion can send part ETags back to Galpi.

`ARTIFACT_BLOB_UPLOAD_TTL` sets the upload session and URL lifetime from `1m`
to `24h` (default `15m`). `ARTIFACT_BLOB_DOWNLOAD_URL_TTL` sets the download URL
lifetime from `1m` to `1h` (default `5m`). `ARTIFACT_BLOB_PART_SIZE` sets the
default part size from 1 MiB to 5 GiB. `ARTIFACT_BLOB_DIRECT_TRANSFER=false`
disables signed URLs and forces gateway parts. `ARTIFACT_BLOB_CAPABILITY_TTL`
sets the one-time single-upload capability lifetime from `1m` to `24h` (default
`1h`). `ARTIFACT_BLOB_UPLOAD_GC_INTERVAL`
sets the expired upload sweep interval from `1m` to `24h` (default `1h`). Upload
sessions and proxy parts are stored under the artifact prefix so any replica
can continue them. Aborted sessions remove their parts. An abandoned session
expires after its TTL. The upload sweep waits a 24-hour grace period, then
removes its session, proxy parts, staging object, and S3 multipart upload.

Set `ARTIFACT_REVISION_MAX_BYTES` and `ARTIFACT_BLOB_MAX_BYTES` to configure
the maximum binary revision and uploaded blob sizes in bytes. Defaults are
3 MiB and 256 MiB. The revision limit accepts an integer from 1 to 1 GiB. The
blob limit accepts an integer from 1 to 5 TiB. A single-request blob upload is
still capped at 1 GiB; larger blobs use upload sessions. Lowering the blob
upload limit does not prevent reads of blobs already stored under the previous
limit. Lowering the revision upload limit also preserves reads of previously
stored revisions up to the 1 GiB maximum.

Revision uploads have a configurable whole-request deadline and admission limit.
The deadline covers multipart reading, storage calls, and generation retries. Set
`ARTIFACT_REVISION_UPLOAD_TIMEOUT` from `1s` to `30m` (default `30m`) and
`ARTIFACT_REVISION_UPLOAD_CONCURRENCY` from 1 to 128 (default 32). Admission happens
before multipart parsing; a full admission limit returns HTTP 503. Metadata is
limited to 2 KiB. Empty binary bodies are allowed. Duplicate, missing, extra,
or misordered parts, encoded parts, and truncated multipart delimiters are
rejected before any revision mutation. Standard MIME epilogues are allowed.
The previous JSON/base64 request and response formats are replaced by this
binary transport; clients must update their encoding.

The server copies a revision body to a private temporary file while computing
SHA-256. The storage adapter uploads a rewindable reader with bounded buffers.
Generation retries reuse that file. Identical operation retries compare the
existing bytes as streams. A request is acknowledged only after the same
metadata, journal, lifecycle, and archive-durability checks as before. Temporary
files are removed after success, failure, cancellation, or response completion;
they are not part of durable recovery. An abrupt process exit can leave temporary
files until the temporary volume is cleared or recreated. Existing stored records
and revision IDs do not change.

Revision GET and operation-lookup responses use `multipart/mixed`: a `metadata`
JSON part containing `revision`, `record`, and `size`, followed by a binary
`body` part. The server verifies the complete stored body before sending response
headers. Up to 128 concurrent revision downloads are allowed; additional requests
receive HTTP 503. Reads retain the 1 GiB hard maximum when an upload limit is
lowered. SDK buffers and the JSON metadata stay bounded independently of body
size. Defaults remain 3 MiB for revisions and 256 MiB for blobs.

Example upload (the metadata part must precede the body part):

```sh
curl --fail-with-body -X PUT \
  -F 'metadata={"parent":"","operation":"write-1","actor":"writer","action":"save"};type=application/json' \
  -F 'body=@page.json;type=application/octet-stream' \
  'http://127.0.0.1:8101/api/v1/artifact/workspaces/demo/collections/pages/artifacts/home'
```

Blob transfers up to 1 GiB stage data on local temporary storage. The service
allows up to 32 concurrent blob uploads and verifies a whole blob before serving
it, even for a range request. Size the temporary directory for expected
concurrent uploads and verified reads. Larger blobs stream ranges directly from
object storage after upload-time verification and do not need a full local copy.
Uploads have a 30-minute read deadline per request. Use ranged reads or
a download URL when the gateway response limit is below the object size.
Large reads pin the provider ETag or generation recorded at commit time when the
provider exposes one. The service does not rehash the full object for every
range request. Enable bucket versioning or provider integrity features when
storage-level corruption must also be detected. A large blob without commit
metadata triggers one full verification before its first range response.

Set `ARTIFACT_MEM_CACHE_BYTES` to control the total in-memory LRU cache budget
for verified immutable records, small revision bodies, releases, and small
blobs (default 32 MiB split across caches; set to `0` to disable).

Set `ARTIFACT_BLOB_CACHE_BYTES` to a byte capacity from 0 to 64 GiB to enable
a process-local verified disk LRU cache shared by blobs and large immutable
revision bodies. The default is 0 (disabled). Set `ARTIFACT_DISK_CACHE_DIR`
(e.g. a dedicated `emptyDir` mounted at `/var/cache/galpi`) to isolate cached
files from `/tmp` upload spools. Each miss fetches and verifies the complete
body. Hits serve byte ranges from the verified local file without fetching the
object again. Entries use LRU eviction; active readers retain their files. The
cache uses a private temporary directory, trusts no files from earlier
processes, and is removed on shutdown. Reserve cache storage for the configured
capacity plus active concurrent downloads. Cache hits do not check for later
remote corruption; they return the previously verified immutable content.

In HA clusters without a consistent-hashing frontend proxy, enable self-relaying
peer cache routing via `pkg/peercache` by setting:
- `ARTIFACT_PEER_CACHE_SERVICE`: Kubernetes Headless Service DNS name (or
  `ARTIFACT_PEER_CACHE_PEERS` for a comma-separated static list)
- `ARTIFACT_PEER_CACHE_SELF` (or `POD_IP`): this Pod's HTTP base URL (required
  when peer cache routing is enabled)
- `ARTIFACT_PEER_CACHE_REFRESH`: optional discovery interval (`1s`–`5m`, default `5s`)

Immutable `GET` reads (`/api/v1/blobs/workspaces/{ws}/{sha256}`,
`/api/v1/artifact/workspaces/{ws}/collections/{col}/blobs/{sha256}`, and
`/api/v1/artifact/workspaces/{ws}/collections/{col}/artifacts/{name}/revisions/{rev}`)
are consistently hashed to one owning Pod with 1-hop loop protection
(`X-PeerCache-Hop: 1`) and transparent local fallback if the owning peer fails
before sending headers. External reverse proxies or ingresses in front of Galpi
should strip client-supplied `X-PeerCache-Hop` headers.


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
revision pending and resolved records and historical release journals for
recovery. Revision attempts keep separate in-memory recovery state per operation;
an unresolved attempt does not serialize unrelated committed reads or writes.
Readiness can still report an unresolved idle attempt. Do not remove durable
journals independently.

New release creation and activation use an application request ledger inside
the same Rhiza transaction as their metadata changes. The ledger keeps input
identity and success or conflict outcomes indefinitely, including activations
that made no state change. Repeating such a conflict cannot become a success
after later state changes. New release requests do not write pending/resolved
objects. Historical release journals are recovered after their schema is
initialized and before serving requests. The configured `async` or `before-ack`
durability still applies; a canonical local read alone does not prove remote
archive durability.

A new release-ledger format marker prevents older binaries from reopening the
same state. Keep the marker with every backup. Binary rollback requires a
consistent pre-upgrade backup, including both storage prefixes.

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
can make this startup slow; size any Kubernetes `startupProbe` window to
accommodate the migration.

Request IDs and the records needed to prove their outcomes have no expiry. New release request ledger rows also have no expiry.
Do not prune them by age or during backup, migration, or garbage collection.
Monitor `galpi_journal_receipts` and provision storage for continued growth.

After journal compaction starts, Galpi v0.1.0 cannot safely reopen the same
storage. A format fence makes the older binary fail at startup rather than ignore
the compact receipts. Back up both the Rhiza archive and artifact prefix before
upgrading; roll back the binary only together with a consistent pre-upgrade backup.

## Build and test

From the module root, run `go test -tags s3,gcs,azure ./...` for the unit tests. Build the image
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
normal `go test -tags s3,gcs,azure ./...` run skips this test without the isolated endpoint.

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

Monitor Rhiza archive health and periodically verify recovery with the matching
artifact bodies.

## Maintenance and release checks

In operator-managed HA clusters, retired-peer and quorum recovery are handled
by the Rhiza operator (`Storage.enable_reconfiguration: true`), and
`POST /api/v1/maintenance/peers/{node-id}/recover` returns `409 Conflict`.
In local single-node mode, the same endpoint also returns `409 Conflict`.

Metadata count metrics refresh immediately when `WatchTables` observes changes
to `galpi_journal_receipt` or `galpi_outbox`, and at least once every 30 seconds
as a liveness check. Failed refreshes report `galpi_metadata_stats_up 0` and
retain prior values; use `galpi_metadata_stats_age_seconds` to detect stale data.

Image publication requires a successful `CI` push run on `main` for the exact
tagged source commit. That workflow includes Go tests and the three-provider
Floci contract. A PR-only run or successful run for another commit does not
satisfy the gate.

Revision staging shares temporary storage with blob transfers and the optional
blob cache. Reserve space for the admitted revision uploads, two largest stored
revision downloads, two largest stored blobs, and the cache. In bytes, a safe
planning minimum is `revisionUploadConcurrency * revisionMaxBytes +
2 * largestStoredRevisionBytes + 2 * largestStoredBlobBytes + blobCacheBytes`.
Use stored maxima when limits have been lowered. Disk exhaustion fails the
request and removes its temporary file; it does not authorize a metadata commit.
