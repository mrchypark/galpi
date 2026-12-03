# Automatic cleanup and recovery limits

Galpi periodically removes eligible, unreferenced artifact bodies without
stopping normal writes. It uses Rhiza to check upload generations and object
storage to coordinate protection and deletion of each body. Rhiza remains
responsible for backing up and restoring metadata.

## Scope and limits

- Only bodies written with the `enroute/v2` key format are candidates. Bodies
  in older formats, including existing legacy bodies, are retained.
- A body is eligible only after its upload generation has expired, it is not
  referenced by current revision history, and an unreferenced observation has
  aged at least six hours according to the object store. The interval is a
  minimum, not a deletion deadline.
- Each listing page can require two scans of the revision history. Large
  histories can make cleanup slow even when the listing page limit is small.
- A write known not to have reached Rhiza, or known to have been rejected or
  to have made no change, can release its protection after its lifecycle is
  fenced. A retry uses a fresh body key.
- If the process loses the outcome of a submitted request, its protected body
  can remain indefinitely even when it is actually orphaned. The collector
  does not reclaim every orphan or bound the growth of retained bodies.
- Protection and collection records also remain in object storage. Plan
  capacity for these records and for the retained bodies. Do not delete the
  records independently.

The last limitation protects retained recovery points. After restoring an old
Rhiza state, the current state may not reference a body that a newer retained
recovery point still needs. An uncertain request that never committed and one
that committed in that newer point can appear identical to the collector. The
current implementation retains both. Reclaiming them requires a defined limit
on recoverable points or a way to check every retained recovery point.

## Configuration and recovery

Cleanup runs hourly by default. Set `ARTIFACT_GC_INTERVAL` to an empty string
to disable it or to a positive Go duration to change the interval. Set
`ARTIFACT_GC_LIMIT` to an integer from 1 to 1000 to limit each listing page.
The corresponding Helm values are `artifact.gc.interval` and
`artifact.gc.limit`. Multiple nodes may collect concurrently without a global
writer admission gate. During uninterrupted operation,
successive generation advances are spaced by at least ten minutes of
object-store time. Each scheduler restart uses a new pacing identity, so a
restored counter cannot reuse an older, already-mature pacing record.

At startup, Galpi can resolve some pending revisions from another node when
Rhiza confirms their outcome or a collection marker exists. An unresolved
intent from a permanently removed peer may remain when Rhiza reports its
outcome as unknown or expired and no collection marker exists. After fencing the retired writer and all in-flight requests, an operator can
invoke `POST /api/v1/maintenance/peers/{node-id}/recover` with
`{"writer_fenced":true}` on a live node. The endpoint refuses a peer still
listed as a voter. Keep the identity retired throughout recovery. The request
assertion does not fence infrastructure. These intents are not automatically
recovered merely because a node was removed.

Before upgrading, stop any older collector that can delete generation bodies.
For whole-generation disaster recovery, fence the old writers and resolve
their in-flight requests before restoring Rhiza. A timeout alone does not prove
that a request cannot arrive later. Follow Rhiza's recovery procedure; an object
archive alone does not authorize a replacement quorum.

Keep the entire artifact prefix, including bodies, journals, and protection and
collection records, with each retained Rhiza recovery point. Do not restore an
older artifact prefix while keeping a newer Rhiza recovery point: the newer
point can require bodies or records absent from the older prefix.

`async` remains the default Rhiza archive mode. It can lose acknowledged
metadata and retry records that had not reached the archive when the
authoritative local data is lost. Use `before-ack` when those acknowledgements
must survive that loss.

## Reference lookup and integrity

History changes update a body-key reference projection in the same Rhiza
transaction. SQL triggers increment an audit epoch on every history or
projection insert, update, or delete. Before trusting a negative lookup, Galpi
validates every history record and its projection at one unchanged epoch.
It reuses that validation only while the epoch is unchanged. Any change forces
another audit; a concurrent change, missing projection, or corrupt record
prevents deletion for that cycle. The collector checks again after claiming a
body. Writers remain free to commit while the audit runs; sustained changes
can defer collection. The initial backfill runs once and is archived with its
completion marker. This optimization does not certify arbitrary out-of-band
physical storage edits; recovery continues to depend on Rhiza's storage checks.

## Verification boundary

`./scripts/rhiza-cloud-contract.sh` runs provider contract tests against isolated
S3, GCS, and Azure emulators. Real S3-compatible tests use disposable buckets
and the `GALPI_TEST_REAL_S3_*` environment variables; see
[artifact-service.md](artifact-service.md#recovery-verification). The tests
exercise failed and delayed writes, collection, Rhiza recovery, and quorum
loss. Emulator and isolated S3 results do not establish production GCS or
Azure behavior, cloud failover, or exhaustive failure interleavings.

Retired-peer recovery requires Rhiza membership inspection. In the pinned Rhiza
version this is available only for a cluster created with
`RHIZA_ENABLE_RECONFIGURATION=true` (Helm:
`rhiza.cluster.enableReconfiguration: true`). The default remains false;
Galpi does not enable membership changes implicitly. Do not change the
reconfiguration mode of an existing archive without following Rhiza's
compatibility and recovery rules. A membership snapshot is observational;
operator fencing must remain in force throughout recovery.
