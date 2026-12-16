# Artifact chart

By default this chart runs one Galpi replica and exposes its direct
API through a ClusterIP Service. The artifact process listens on all Pod
interfaces so the Service and Kubernetes HTTP probes can reach `/healthz` and
`/readyz`.

The chart is disabled by default. Enable it only with an artifact binary that
uses the following environment variables:

- `ARTIFACT_LISTEN`
- `ARTIFACT_RHIZA_DIR`
- `ARTIFACT_RHIZA_OBJECT_CONFIG`
- `ARTIFACT_OBJECT_PREFIX`

The Rhiza object-store source must already exist. Set exactly one of
`artifact.objectSecret` or `artifact.objectConfigMap`, plus
`artifact.objectConfigKey`. Use a Secret for object-store credentials. Use a
ConfigMap only when the Rhiza object JSON contains no sensitive data. Give the
artifact service a distinct `artifact.objectPrefix`. For an object-store endpoint with a private CA, set
`artifact.caConfigMap` to a ConfigMap containing `ca-certificates.crt`. The
artifact container uses this trust bundle. In local mode the Rhiza directory
is an `emptyDir`, so object storage must contain all durable Rhiza state.

`artifact.tempStorageSize` defaults to `2Gi`. Verified blob transfers up to
1 GiB use temporary disk space, including for integrity verification. Larger
blobs stream ranges from object storage. Size this volume for the verified
transfer size and available node storage.
`artifact.revisionMaxBytes` and `artifact.blobMaxBytes` set the respective
body limits in bytes. They default to 3145728 (3 MiB) and 268435456
(256 MiB). Revision bodies accept values from 1 through 1073741824 (1 GiB).
Blob bodies accept values from 1 through 5497558138880 (5 TiB); a single
request remains limited to 1 GiB and larger blobs use upload sessions.
`artifact.blobS3PublicEndpoint` sets the browser-reachable S3 origin used for
signed URLs. `artifact.blobUploadTTL`, `artifact.blobDownloadURLTTL`,
`artifact.blobUploadGCInterval`, `artifact.blobCapabilityTTL`,
`artifact.blobPartSize`, and `artifact.blobDirectTransfer` control the transfer
session defaults, one-time upload capability lifetime, and expired upload sweep.

## Optional Google Drive bodies

Set both `artifact.drive.configSecret` and
`artifact.drive.authSecret` to enable the Google Drive body backend.
The chart mounts the configuration directory at `/etc/artifact/drive` and the
authentication directory at `/etc/artifact/goauthy`, both read-only. It sets
`ARTIFACT_DRIVE_CONFIG=/etc/artifact/drive/drive.json`. Directory mounts let
Kubernetes update rotated Secret data without a Pod spec change. The default
configuration key is `drive.json`; set `artifact.drive.configKey` when the
configuration Secret uses another key. The authentication Secret is mounted
without `items` or `subPath` and can hold the subject token, client secret, and
DPoP key files named by the JSON configuration.

The Drive configuration and authentication data are separate Secrets. The chart
rejects a release when only one is set. When both are empty, it does not set
the Drive environment variable or mounts, and Galpi uses its existing S3, GCS,
or Azure body backend.

Use a new, isolated `artifact.objectPrefix` for Drive. The Rhiza archive and
the full artifact prefix remain required. See
[Google Drive bodies](../../../docs/google-drive.md) for the configuration,
credential, recovery, and migration limits.

`artifact.durability` defaults to `async`. Set it to `before-ack` to wait for
Rhiza archive persistence before acknowledging writes. With `async`, a Pod
replacement that loses its local data before synchronization can lose
acknowledged metadata and retry records. In Local mode, use `before-ack` when
that loss is unacceptable.
Earlier Galpi versions required `before-ack`. Set `artifact.durability` to
`before-ack` before upgrading an existing release if it must keep that
guarantee; leaving it unset selects `async`.

`ARTIFACT_LISTEN` is `0.0.0.0:<artifact.port>`. The first startup after a
journal upgrade validates and compacts legacy records. Set
`startupProbe.failureThreshold` and `startupProbe.periodSeconds` for the
expected migration time; their defaults allow approximately three minutes.

Set `image.digest` to a `sha256:` digest to pin the image bytes. When a digest
and tag are both set, the chart uses the digest.

Set `networkPolicy.enabled` and provide `networkPolicy.allowedSources` as
Kubernetes NetworkPolicy peer selectors to restrict API ingress. An empty list
denies API ingress. This requires a network plugin that enforces NetworkPolicy.

## Rhiza cluster infrastructure

This chart deploys direct local or cluster mode with its own PVCs. It does not
deploy the operator-managed embedded runtime or embedded GuardOnly recovery;
use [`deploy/operator-embedded`](../../operator-embedded/README.md) for that
topology.

Rhiza v0.41 storage is not compatible with earlier data directories, WALs, or
archive prefixes. Use fresh storage for a v0.41 deployment, or export data
logically with the previous release first. Later Rhiza releases require
re-validation of the chart against their CRD, RBAC, and guard contracts.

Set `rhiza.cluster.enabled` to create a three-voter StatefulSet. Cluster mode
has an isolated three-node Floci S3 test, but crash recovery, migration, and
production-cloud failover still need verification. The single-node Deployment
remains the default.

The cluster uses a headless peer Service with `publishNotReadyAddresses` and
parallel Pod management. Each voter receives its own persistent `data` PVC.
Set `rhiza.cluster.existingSecret` to an existing Secret, then provide the
keys that contain `RHIZA_CLUSTER_MEMBERS` and `RHIZA_PEER_TOKENS`. The chart
also reads the distinct `RHIZA_ADMIN_TOKEN` from `adminTokenKey`. The chart
does not create credentials. Peer URLs use `quic://` and the UDP
`rhiza.cluster.peerPort`; the API Service stays TCP on `artifact.port`.
Each member ID must match its StatefulSet Pod name. Its peer URL must resolve
through the headless Service, and its public key must match the node's token.
The cluster ID, identities, membership, PVCs, and archive are durable state.
The default topology-spread policy is strict: required pod anti-affinity and
`DoNotSchedule` spread voters across distinct `kubernetes.io/hostname` values,
or an unschedulable voter remains pending. The chart also creates a PDB with
`minAvailable: 2`, so a voluntary disruption cannot remove quorum. For a
single-node development cluster only, set
`rhiza.cluster.topologySpread.whenUnsatisfiable` to `ScheduleAnyway`. This
disables both strict scheduling controls, permits colocated voters, and does
not provide node-level fault tolerance.

Automatic orphan collection runs hourly by default. Set `artifact.gc.interval`
to an empty string to disable it, or use another positive Go duration.
`artifact.gc.limit` limits objects inspected per page, from 1 to 1000.
The collector supports both `async` and `before-ack`, and it does not close
the writer admission gate. It scans only the new `enroute/v2` body keys.
Earlier body formats are retained. A body whose commit outcome is uncertain is
also retained. This protects
retained Rhiza recovery points, at the cost of extra object storage.
Before upgrading, stop any older collector that can delete generation bodies.
Before disaster recovery, fence old writers and resolve their in-flight requests.
Do not remove or restore an older copy of the artifact prefix while keeping a
newer Rhiza recovery point; the arbitration records must remain authoritative.
During uninterrupted operation, generation advances are spaced by at least
10 minutes of provider time.
See [Automatic cleanup and recovery limits](../../../docs/automatic-cleanup.md)
for retained objects and recovery requirements.

Do not switch an existing local deployment directly to cluster mode or reuse
its Rhiza archive. Local and cluster archives use different formats.

When NetworkPolicy is enabled, peer Pods may reach only the UDP peer port.
`networkPolicy.allowedSources` still controls TCP API ingress and does not
grant peer access.

Example values:

```yaml
enabled: true
image:
  repository: example.com/galpi
  tag: "1.0.0"
artifact:
  objectSecret: artifact-rhiza
  objectPrefix: tenant-a-artifact
```

Cluster example:

```yaml
rhiza:
  cluster:
    enabled: true
    clusterID: tenant-a
    existingSecret: artifact-rhiza-cluster
    clusterMembersKey: cluster-members
    peerTokensKey: peer-tokens
    adminTokenKey: admin-token
    # Development-only: permits all voters on one node.
    topologySpread:
      whenUnsatisfiable: ScheduleAnyway
```

## Transfer limits and cache

`artifact.revisionUploadTimeout` defaults to `30m` and accepts durations from
`1s` to `30m`. `artifact.revisionUploadConcurrency` defaults to 1 and accepts
1 through 4. Requests above the concurrent revision limit receive HTTP 503.
Revision metadata is JSON and bodies are binary multipart data. Bodies use
private temporary files and bounded SDK buffers. Two revision downloads can
stage concurrently. Size `artifact.tempStorageSize` for admitted revision
uploads, two largest stored revisions, two largest stored blobs, and the cache;
include historical objects larger than newly lowered upload limits.

`artifact.blobCacheBytes` defaults to 0 (disabled). A positive value, up to
64 GiB, caches fully verified blob files for repeated and range reads. Set
`artifact.tempStorageSize` to cover the cache plus twice the largest stored
blob, including older blobs larger than a newly lowered upload limit.

`rhiza.cluster.enableReconfiguration` defaults to false. Set it to true when
creating a cluster that needs Rhiza's certified voter replacement and Galpi's
retired-peer recovery endpoint. All voters must opt in. Follow Rhiza's archive
compatibility rules; this value is not an automatic migration of an existing
cluster. The Rhiza management listener remains separate from the Galpi API.
