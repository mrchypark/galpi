# Concurrent maintenance design

Status: superseded design, not enabled. The current generation collector uses
no global maintenance gate. See [Enroute design evaluation](enroute-design-evaluation.md)
and [automatic cleanup](automatic-cleanup.md) for its behavior and limits.

Each revision write must reserve a unique body key in Rhiza before its object
PUT. The revision head update must be conditional on that reservation still
being writable. The head update and the reservation's transition to referenced
must commit in one Rhiza transaction. A rejected or canceled attempt can be
marked abandoned. A collector may claim an abandoned attempt only by a Rhiza
compare-and-set that prevents every later revision commit for that key.

The collector must retain a durable tombstone and retry deletion. A PUT sent
before abandonment can complete after a successful DELETE. Observing a missing
object once is therefore not proof that cleanup has finished. Keys are never
reused. The collector must not delete older hash-only objects or generation
keys written before this protocol: their writers did not reserve a claim.

Before an irreversible DELETE, the claim and all preceding relevant decisions
must be included in a durable Rhiza archive. This barrier is required even when
normal requests use async durability. A restored archive must not permit a
previously deleted object key to become referenced again.

Rhiza's existing archive owns metadata backup and recovery. Galpi must retain
artifact bodies referenced by every supported Rhiza recovery point. This design
does not require Galpi to copy a Rhiza archive or create a logical SQL backup.

Before enabling the replacement, test object PUT and DELETE requests whose
responses are lost, delayed requests that complete after deletion, concurrent
revision commits and collection, archive rollback in async mode, backup pin
loss, and isolated restoration while writes continue. Verify S3, GCS, and Azure
through their adapters and test the deployed storage separately. Stop all old
writers before switching protocols; old processes do not honor the new claims.
