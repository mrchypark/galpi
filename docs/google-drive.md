# Google Drive bodies

Galpi can store binary artifact revision and blob bodies in one Google Drive
folder. This backend is optional. When `ARTIFACT_DRIVE_CONFIG` is absent,
Galpi uses the existing S3, GCS, or Azure body backend.

Drive stores binary bodies only. Rhiza still stores artifact metadata, release
state, and history. The artifact object prefix still stores journals, garbage
collection and CAS safety records, and permanent Drive ID mappings.

## Configuration

Set `ARTIFACT_DRIVE_CONFIG` to a readable JSON file. The required body-backend
fields use this shape:

```json
{
  "folder_id": "opaque Drive folder ID",
  "goauthy": {
    "issuer": "https://...",
    "grant_id": "...",
    "provider_id": "...",
    "connection_generation": "...",
    "account_id": "...",
    "scopes": ["https://www.googleapis.com/auth/drive.file"],
    "credential_version": 1,
    "resource": "https://galpi.../connections",
    "consumer_client_id": "galpi",
    "subject_token_file": "/etc/artifact/goauthy/subject-token",
    "client_secret_file": "/etc/artifact/goauthy/client-secret",
    "dpop_key_file": "/etc/artifact/goauthy/dpop-key.json"
  }
}
```

Use the folder's actual opaque ID. The `root` alias is not accepted because
returned parent IDs must match the durable mapping exactly.

### Service account mode

For an unattended worker, set `goauthy.auth_mode` to `client_credentials`.
Remove `subject_token_file` and `dpop_key_file` from the example. Set
`consumer_client_id` and `client_secret_file` for a confidential service
account. Keep the issuer, resource, grant, account, scopes, generation and
credential version pins. The owner must explicitly allow unattended access on
this specific OAuth credential-delivery grant. To use automatic refresh, enable
the provider's on-demand policy and separately grant refresh permission.

Galpi obtains a short-lived service token, then requests a credential for each
Drive operation. GoAuthy handles provider refresh. A rejected delivery stops
the operation. There is no user-token or manual-refresh fallback. A new grant
or reconnection can require updated pins. Keep the client secret in a
read-only Secret and never store provider tokens in Galpi.

### User token exchange mode

The following instructions apply when `auth_mode` is absent or set to
`token_exchange`.

Mount both Secrets as read-only directories at `/etc/artifact/drive` and
`/etc/artifact/goauthy` in the Galpi pod spec. The
configuration Secret provides `drive.json`. The authentication Secret is
mounted as a complete directory, without `items` or `subPath`, and can contain
`subject-token`, `client-secret`, and `dpop-key.json`. Kubernetes can update
rotated Secret data. Galpi reads the subject token and client secret when it
needs a new delegation token. It loads the DPoP key at startup. Restart the
pods after you rotate that key.
The key file is a private P-256 JWK with `kty`, `crv`, `x`, `y`, and `d` fields.
Delegation tokens stay in process memory. After a restart, the subject token
file must contain a current human token so Galpi can obtain a new delegation.

The Google connection requires scoped `credential_delivery` consent from a
human connection. Galpi is a confidential execution consumer. Its
`consumer_client_id` is the confidential Basic client ID. Galpi exchanges an
externally renewed human subject token for a DPoP delegation token through the
current GoAuthy token endpoint. It signs `/credential` requests with DPoP.
Galpi does not store a Google refresh token or open an OAuth browser login.

Galpi retrieves a Google credential for each Google HTTP request, including
upload chunks. It validates the connection, account, scopes, version, and
expiry before sending the request. It does not persist Google access tokens.

Credential delivery does not refresh an upstream provider token. When a
credential is unavailable, Galpi checks `/credential-status`, retries delivery
once, and can request one explicit `/refresh`. GoAuthy enforces the grant's
`allow_refresh` permission. If another worker is refreshing the credential,
Galpi polls at five-second intervals for up to one minute. Request cancellation
stops that wait. An uncertain or terminal
failure requires the user to reconnect. Expired or revoked credentials stop
new Google calls. Galpi does not retry an uncertain refresh exchange.

This protocol follows GoAuthy's
[connection-use grant contract](https://github.com/mrchypark/goauthy/blob/2903bf163c15e5ec36171cbd3926e954493bfa03/docs/connection-use-grants.md).

## Immutable body protocol

Galpi creates one immutable Drive file for each binary revision or blob body.
It generates the Drive ID and persists its mapping before upload. It never
finds a body by name and does not use native Drive revisions.
Upload retries use the same pre-generated ID and verify existing bytes on a
`409 Conflict`. Google documents this retry behavior in its
[upload guide](https://developers.google.com/workspace/drive/api/guides/manage-uploads#use_a_pre-generated_id_to_upload_files).

The configured OAuth connection must be able to create, read, and delete files
in the selected folder. Do not edit, move, convert, trash, or delete Galpi files
through the Drive UI or another application.

## Large blob resumable relay

Blob uploads up to 256 MiB can arrive through the normal single request path.
For larger blobs, Galpi creates a Google Drive resumable upload session and
returns parts that point back to Galpi. Each part is forwarded to the same
Drive session, in order, at its part offset. Galpi does not store those parts
in the artifact object store or reassemble them later. The final part finalizes
the Drive file, and `complete` verifies the full stored SHA-256 before returning
the receipt. The Drive provider limit is 5 TB and the relay accepts at most
20,000 parts of 256 MiB.

Completion downloads the full Drive body to verify its SHA-256. Large files can
therefore take a long time to complete, and the client timeout must cover a full
read. Google Workspace accounts can also have a daily upload quota of 750 GB per
24 hours.

The resumable session URL is stored in the durable upload session record. Any
replica can continue the upload, but parts must arrive in order. An expired or
aborted session cancels the Drive session. Drive file IDs remain in the durable
mapping, as with small bodies.

For clients that must send one original request, use `mode: "single"` at
`uploads/init`. Galpi returns a one-time `single_url` and a Drive resumable
session. The client sends one PUT with the exact declared `Content-Length` to a
dedicated capability ingress. Galpi streams the body to Drive without storing it
on local disk or in the artifact object store. The token is consumed by the
first attempt and expires after `ARTIFACT_BLOB_CAPABILITY_TTL`. The capability
URL is a bearer credential and must be protected by a dedicated ingress and
network policy.

Galpi retains Drive ID mappings after body deletion. This handles lost upload
acknowledgements and delayed file creation. Retained mappings can increase
metadata scan cost. Do not delete a mapping or marker independently.
Collectors can repeat Drive delete requests for retired mappings. Include
these requests when you plan Drive quota use.

Rhiza archive behavior remains unchanged. The `async` and `before-ack`
durability modes apply to the Rhiza archive as before. Drive does not change
when Galpi acknowledges Rhiza persistence.

## Recovery and migration

Back up and restore all three resources together:

- the Rhiza archive;
- the complete artifact object prefix, including journals, mappings, and
  markers; and
- the Drive folder with its immutable binary files.

Restoring only the Rhiza archive is not sufficient. Never delete or restore
mappings or markers independently from the prefix. All nodes must use the same
Google account, Drive folder ID, and artifact prefix.

Use a fresh, isolated artifact prefix when you enable Drive. Galpi does not
automatically migrate existing bodies into Drive. Plan and run a separate,
verified migration before serving existing bodies from this backend.
If a prefix has no backend binding, Galpi rejects Drive startup when that
prefix contains any objects or Rhiza contains existing revision metadata.
Use a separate deployment for new Drive data until you have a verified
migration. Once bound, its provider, account, and folder
cannot change. Stop older writers before you configure a fresh namespace.

Do not switch a running native deployment to Drive through a rolling update.
Provision a separate deployment with fresh metadata, archive, and artifact
prefixes. Every node in that deployment must use the same backend.
An empty-prefix check does not prove that an older process has stopped.
Older binaries do not obey the backend binding, and Galpi cannot cancel their
already dispatched storage writes. If you reuse a namespace outside this
supported setup, first stop and fence every old writer at the storage or
network boundary. No automatic native-to-Drive migration is provided.

Local fake-HTTP tests can check request behavior. They do not establish parity
with the live Google Drive service.

## Verification

The Go tests cover DPoP signatures and nonce challenges, credential refresh,
scope and identity checks, lost acknowledgements, and immutable uploads through
the native Drive SDK. The Floci contract test uses the native S3, GCS, and
Azure SDKs for mapping and recovery records. It restores Rhiza metadata and
checks both revision bodies, release rollback, and operation retries.

```sh
go test ./...
go test -race ./internal/artifact -run '^TestDrive' -count=1
go test ./internal/artifact -run '^TestDriveResumableBlobUpload$' -count=1
./scripts/rhiza-cloud-contract.sh
```

These tests use a local Drive protocol boundary and simulated GoAuthy replies.
They do not verify a live Google account, current consent, or a deployed
GoAuthy instance. Run that verification with a dedicated folder and Galpi
grant before you deploy the Drive backend.
