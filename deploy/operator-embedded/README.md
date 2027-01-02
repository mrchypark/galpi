# Operator-managed embedded Galpi

This directory contains example manifests for running Galpi as an embedded
application inside the Rhiza operator's managed HA cluster (Rhiza Core v0.57.1),
including embedded guarded recovery. Later Rhiza releases can change CRDs,
RBAC, or guard semantics and must be re-validated before use. Direct local
single-pod deployments use `deploy/local-example.yaml` instead.

## Storage version requirement

For new clusters, use a fresh object-store prefix and local directory.
Preserve the old cluster and export data logically before migration.

## Prerequisites

- Rhiza operator and CRDs v0.1.13. Install the operator in the same namespace
  as the `RhizaCluster` (the examples use `galpi`). By default the Rhiza
  operator chart watches its release namespace; for multi-namespace installs,
  set `watchNamespaces` (explicit comma-separated namespaces render RBAC and
  `ValidatingAdmissionPolicyBinding` in each listed namespace; `"*"` watches
  all namespaces and requires tenant namespaces to supply their own
  `rhiza-managed-host` ServiceAccount/RBAC), and tune `pollInterval` and
  `concurrency` as needed. Run these commands from `deploy/operator-embedded`
  with Bash, Helm, jq and kubectl after creating the target namespace. The chart renders `repository:tag`.
  Include the digest from the example profile in the tag so Kubernetes
  pulls the same immutable image for the operator and new init containers.

  ```sh
  set -eo pipefail
  digest=$(jq -er '.InitImage | capture("^ghcr[.]io/mrchypark/rhiza-operator@(?<digest>sha256:[0-9a-f]{64})$").digest' runtime-profile.example.json)
  manifest=$(helm template rhiza oci://ghcr.io/mrchypark/charts/rhiza-operator --version 0.1.13 -n galpi --include-crds \
    --set-string "image.tag=v0.1.13@${digest}")
  kubectl apply --server-side --dry-run=server -f - <<<"$manifest"
  kubectl apply --server-side -f - <<<"$manifest"
  kubectl -n galpi rollout status deployment/rhiza-operator --timeout=180s
  image=$(kubectl -n galpi get deploy rhiza-operator -o jsonpath='{.spec.template.spec.containers[0].image}')
  test "$image" = "ghcr.io/mrchypark/rhiza-operator:v0.1.13@${digest}"
  ```

  If the dry run reports a CRD ownership conflict, stop and reconcile the
  schema through the existing CRD manager before applying the chart.

  For existing clusters, update the CRDs and chart RBAC with the operator.
  Keep the immutable runtime Secret and the active Service selector intact.
  The chart grants the operator `get`, `create` and `delete` on
  `poddisruptionbudgets.policy`. Keep PDB management enabled by default.
  Before a downgrade, review the [operator rollback requirements](https://github.com/mrchypark/rhiza/blob/operator/v0.1.13/deploy/operator/README.md).

  The chart also installs a `ValidatingAdmissionPolicy` (`admissionregistration.k8s.io/v1`,
  Kubernetes 1.30+) that blocks direct `spec.replicas` changes on Rhiza-managed
  Deployments while permitting normal updates such as `kubectl rollout restart`.
  When using `watchNamespaces`, apply `guard-only-rbac.yaml` in each target
  namespace with subjects pointing to the operator ServiceAccount. This guide
  keeps the operator, CR, profile Secret, and Service in one namespace.
- An S3, GCS, or Azure object store that supports conditional HEAD updates.
- Galpi and Rhiza operator images pinned by digest.
- A dedicated namespace and a network policy that restricts the Galpi HTTP
  port to operator Pods and approved application clients. Standard Kubernetes
  NetworkPolicy filters L3/L4 only and cannot restrict `/recovery/probe` by
  HTTP path. The probe requires the admin bearer and returns 403 without it.
  Use an L7 proxy or policy when path-level isolation is required; the probe
  sends the admin bearer over cluster HTTP.
- The base operator RBAC from the Rhiza Helm chart or Kustomize overlay.
  `guard-only-rbac.yaml` is the namespace-local supplement.

### Least privilege and namespace scope

The base `rhiza-managed-host` Role from the Rhiza chart grants get/update on
all `rhizaclusters` and `rhizaclusters/status`, plus pod get/list and
workload get, in the operator namespace. Galpi's supplemental RBAC does not
change that.

Guarded recovery creates replacement targets named `rhiza-dr-*`. The managed-host
account needs access to those generated names, and RBAC `resourceNames`
cannot match a prefix. Run one guarded Galpi cluster per dedicated namespace.
For a non-guarded embedded deployment with one known cluster name, you may
replace the base host Role after chart installation and restrict both
RhizaCluster rules with `resourceNames: [galpi]`. Do not apply that
narrowing when guarded recovery will create `rhiza-dr-*` targets.

## Install

1. Copy `runtime-profile.example.json` outside the repository and replace
   every placeholder. Rhiza Core v0.57.1 uses top-level `WriterImage`, `Service`,
   `Policy`, and optional `TmpSizeLimitMiB` fields, supports
   `Storage.objstore_archive_compression: true` with
   `Storage.objstore_archive_inline: true` (`inline-s2-v1`, creation-time only)
   to inline small S2-compressed batches and avoid extra object-store PUTs on
   `before-ack` writes, enables multi-batch `before-ack` epoch pipelining with
   parallel WAL+S3 barriers and parallel S3 extent uploads (optional tuning
   fields: `objstore_flush_max_slots`, `objstore_flush_max_bytes`,
   `wal_group_commit_delay`), and supports NoPVC sidecar/`podTemplate`
   blue-green rollouts. Use the identical Galpi image digest for `WriterImage`
   and the CR container. Create the immutable Secret:

   ```sh
   kubectl -n galpi create secret generic galpi-runtime \
     --from-file=runtime.json=./runtime.json --dry-run=client -o json |
     jq '.immutable=true' | kubectl apply -f -
   ```

2. Replace the namespace and Service name in `guard-only-rbac.yaml`, then
   apply it.
3. Apply `rhizacluster.yaml`. Wait for all three Pods to become Ready.
   `automaticRecovery: "OFF"` is manual-only. Setting `"A"` or `"B"`
   enables automatic recovery: operator-to-Pod network isolation or a broken
   `/recovery/probe` path can permanently seal a healthy source quorum after
   `failureGraceSeconds` (which can be overridden on the CR via
   `spec.failureGraceSeconds` without recreating the immutable Secret). Enable
   automatic modes only after validating the probe path.
4. Create the independent Service with the CR's actual UID. Keep the Service
   and its UID for the life of the cluster. This manifest is one-time
   bootstrap state: the guard controller owns `spec.selector` during
   recovery. Do not continuously reconcile `spec.selector` from this file.
   If GitOps or automation applies the directory, exclude that field after
   initialization or remove the manifest after cutover. A later apply of the
   bootstrap selector can redirect traffic back to a sealed source.

   ```sh
   uid=$(kubectl -n galpi get rhizacluster galpi -o jsonpath='{.metadata.uid}')
   sed "s|<cluster-uid>|$uid|g" service.yaml | kubectl apply -f -
   ```

5. Verify the guarded contract:
   - Pods carry `RHIZA_GENERATION_GUARD=before-ack-v1`.
   - With `automaticRecovery` set to `"A"` or `"B"`, the `galpi-sql`
     Service receives `rhiza.mrchypark.dev/embedded-guard-armed` after
     authenticated probes confirm quorum.
   - `GET /recovery/probe` without operator authentication returns 403.
   - Managed `/readyz` checks local Host admission, catch-up and Galpi index
     readiness. It does not establish quorum. Check the authenticated guard
     probe and test data requests before upgrading.
   - Writes and linearizable reads through `galpi-sql` succeed.
   - `POST /api/v1/maintenance/peers/<peer>/recover` returns 409. Operator-
     managed clusters use operator recovery instead of peer recovery.

## Scaling

Apply the v0.1.13 CRDs, operator RBAC and supplemental RBAC first. The
managed host reads the named Service to check for recovery requests.
Keep `enable_reconfiguration` enabled. Scale only the RhizaCluster.

```sh
uid=$(kubectl -n galpi get svc galpi-sql -o json | jq -er '.spec.selector["rhiza.mrchypark.dev/cluster-uid"]')
writer=$(kubectl -n galpi get rhizaclusters -o json |
  jq -er --arg id "$uid" '.items[] | select(.metadata.uid == $id) | .metadata.name')
kubectl -n galpi scale rhizacluster/"${writer:?}" --replicas=5
kubectl -n galpi get rhizacluster "$writer" -o custom-columns=TARGET:.spec.replicas,OBSERVED:.status.replicas,VOTERS:.status.appliedVoterCount
```

Wait for all three counts to match and all voters to become Ready before
scaling back to three or requesting recovery. The operator changes one
voter at a time. An active step pauses recovery. A pending recovery
request takes priority over new steps. Keep the image, template and
runtime profile pinned and avoid manual Pod replacement.

## Recovery

### Manual request

Retrieve the current source UID immediately before the request and check the
annotation value. Record the source cluster name and UID before requesting
recovery. Keep both with the recovery evidence in case the Service is lost.

```sh
uid=$(kubectl -n galpi get svc galpi-sql -o json | jq -er '.spec.selector["rhiza.mrchypark.dev/cluster-uid"]')
test -n "$uid" || exit 1
kubectl -n galpi annotate svc galpi-sql \
  "rhiza.mrchypark.dev/recover-source-uid=$uid" --overwrite
got=$(kubectl -n galpi get svc galpi-sql \
  -o jsonpath='{.metadata.annotations.rhiza\.mrchypark\.dev/recover-source-uid}')
test "$got" = "$uid" || { echo "recovery annotation mismatch"; exit 1; }
```

Automatic modes `"A"` and `"B"` start after sustained failure to verify
quorum for `Policy.failureGraceSeconds`. They can also trigger when
the operator is network-isolated from healthy voters. A restrictive
network policy that blocks operator-to-Pod TCP traffic to the application
HTTP port can therefore cause an irreversible seal.

### After recovery starts

- A seal cannot be rolled back. Never redirect traffic back to the sealed
  source or clear the reservation.
- Preserve the source cluster, `galpi-sql` Service, anchor ConfigMap,
  reservation, and replacement `rhiza-dr-*` cluster while resolving failures.
  Restore missing permissions or connectivity and let the same operation
  reconcile.
- Verify the Service selector points to the replacement CR UID and generation
  `0`, application readback through `galpi-sql` returns the pre-recovery
  data, and direct writes to the sealed source are rejected. Keep the operator-managed selector intact. Do not
  reapply the bootstrap Service selector after cutover.
- If the Service is lost after sealing, recreate it under the same name with
  the original source selector and recovery annotation. The controller
  resumes only the original verified seal and reserved target. Set
  `SOURCE_CLUSTER` and `SOURCE_UID` from the preserved source record for
  this operation. Stop if either value is unknown. The source can be a
  previous `rhiza-dr-*` successor.

  ```sh
  uid=$(kubectl -n galpi get rhizacluster "${SOURCE_CLUSTER:?}" -o jsonpath='{.metadata.uid}') || exit 1
  test "$uid" = "${SOURCE_UID:?}" || exit 1
  kubectl -n galpi create -f - <<EOF
  apiVersion: v1
  kind: Service
  metadata:
    name: galpi-sql
    namespace: galpi
    annotations:
      rhiza.mrchypark.dev/recover-source-uid: "$uid"
  spec:
    selector:
      rhiza.mrchypark.dev/cluster-uid: "$uid"
      rhiza.mrchypark.dev/generation: "0"
    ports:
      - {name: http, port: 8081, targetPort: 8081}
  EOF
  ```

  If the source is still unsealed, the target was replaced, or reservation
  evidence is missing, stop and escalate.
- The peer-recovery endpoint (`/api/v1/maintenance/peers/*/recover`) returns
  409 in operator-managed mode. Use the operator recovery path.
- Guarded recovery requires NoPVC writers. Chained recovery keeps a rolling window of
  up to 64 transitions in `status.recoveryHistory` (dropping the oldest entry
  beyond 64). Positive `Policy.maxRecoveriesPerDay` values are clamped to
  `min(maxRecoveriesPerDay, 64)` per 24h (`0` means unlimited daily count).
  Omitting `Policy.cooldownSeconds` defaults to `60`; setting it to `0` or a
  negative value blocks automatic recovery (`AutoBlocked`).

## Optional topologies

- Galpi does not implement Rhiza's partition projections or route requests to
  partition readers. Leave `spec.partitionReaders` unset. Enabling that field
  alone cannot scale Galpi reads.
- **Persistent volumes (`spec.persistentVolume`)**: Setting
  `spec.persistentVolume` switches writers to a PVC-backed StatefulSet to
  avoid cold-start checkpoint restores on large metadata sets. Persistent
  voters require `automaticRecovery: "OFF"` and do not support NoPVC
  blue-green image upgrades; keep NoPVC as the default when automatic DR and
  blue-green upgrades are required.

## Files

- `runtime-profile.example.json`: immutable runtime profile template.
- `guard-only-rbac.yaml`: guard controller and managed-host permissions.
- `rhizacluster.yaml`: 3-voter embedded Galpi cluster.
- `service.yaml`: independent client Service for recovery cutover.

## Native LiveBlueGreen

Install the pinned operator and CRD above. The example profile pins
`InitImage` for new clusters. Galpi embeds Rhiza Core v0.57.1.

Both Blue and Green must contain the native middleware. Use the external
gateway for the first upgrade from Galpi v0.26.0. Before a native upgrade,
route clients to galpi-sql, finish any prior external handoff and confirm
that galpi-sql-handoff is absent. The operator detects that ConfigMap by
name. An existing ConfigMap selects the external protocol.

1. Check that all three voters are ready. Keep all /recovery/ paths private.
   The operator uses the profile admin token for probe, drain, drain-abort
   and handoff. Do not expose these routes at ingress.
2. Set `NEXT_IMAGE` to the target digest. Use the atomic patch in step 3 of
   the external gateway section below. No additional
   gateway, ServiceAccount or control ConfigMap is required.
3. During drain, health and readiness probes return 204. Reads run locally.
   A 503 read waits for Green. Writes wait for the operator to supply Green
   endpoints. Allow for the 90-second queue deadline and normal service time.
   Up to 64 queued requests per Pod can carry up to 4 MiB each, including
   multipart framing. Larger requests can receive 413 during handoff.
   Use the streaming gateway for large uploads. Do not replay ambiguous writes.
4. Verify that the Service UID stays the same, the selector points to Green
   and `recovery-cutover` changes. The operator removes `recovery-source`
   when it arms Green. In that case check for a new `embedded-guard-armed`
   value. Check the old cluster's status.retired.successorUID and
   deploymentCleaned. The operator retains retired Deployments for 48 hours
   by default. Set spec.provisionalRetentionSeconds to zero to disable
   automatic deletion. This field also affects provisional retention.
   Monitor rhiza_operator_retired_deployments_overdue and
   rhiza_operator_retired_deployments_cleaned_total.
   Operator v0.1.13 binds new PodDisruptionBudgets to their workloads.
   After retention expires, check `kubectl -n galpi get pdb --show-labels`.
   The retired writer's PDB should disappear with its Deployment, including
   a matching legacy budget created with `deletionPolicy: Orphan`.
   The active writer should retain its PDB with `maxUnavailable: 1`.

Run `python3 scripts/live-handoff-check.py http://127.0.0.1:18164 --native-context CONTEXT --namespace galpi`
against a disposable cluster with a port forward pinned to Blue. Trigger the
upgrade after the seed succeeds. Keep Blue until the test finishes. The test
checks Service cutover evidence and verifies every accepted artifact.

### Verify the successor before another upgrade

Check that Green records the planned transition from Blue in
`status.recoveryHistory` and that Blue names Green in `status.retired.successorUID`.
If the records disagree, stop further upgrades and inspect the operator logs.
Do not edit recovery evidence or delete the old Deployment to force progress.

```sh
kubectl -n galpi get rhizaclusters -o custom-columns=NAME:.metadata.name,SUCCESSOR:.status.retired.successorUID,CLEANED:.status.retired.deploymentCleaned
kubectl -n galpi logs deployment/rhiza-operator --tail=30
```

## External streaming gateway

Use one temporary gateway for one planned upgrade. It streams the artifact
and blob APIs over HTTP. It holds both reads and writes while Blue drains
and Green starts. Allow at least 180 seconds plus normal request time at the
client and ingress. The queue holds 128 concurrent requests. Overflow and
wait expiry return 503. A gateway Pod failure interrupts requests.
Keep maintenance, readiness and handoff status endpoints private.

1. Start with a healthy three-voter cluster and its original galpi-sql
   Service. Use an image built from this revision for the gateway. Set
   GATEWAY_IMAGE and NEXT_IMAGE to immutable image references. Check the
   current namespace and context before running these commands.

   ```sh
   svc=$(kubectl -n galpi get svc galpi-sql -o jsonpath='{.metadata.uid}')
   src=$(kubectl -n galpi get svc galpi-sql -o jsonpath='{.spec.selector.rhiza\.mrchypark\.dev/cluster-uid}')
   sed -e "s/<service-uid>/$svc/g" -e "s/<cluster-uid>/$src/g" \
       -e "s|<gateway-image>|${GATEWAY_IMAGE:?}|" handoff.yaml |
     kubectl create -f -
   kubectl -n galpi wait --for=condition=Ready pod/galpi-handoff --timeout=120s
   ```

2. Route all artifact and blob traffic to galpi-handoff:8081. Preserve the
   original Host and authorization headers. Drain existing direct connections
   to galpi-sql before starting the upgrade. Keep galpi-sql under operator
   control. Do not scale or restart the gateway or reapply its ConfigMap.
   Verify that GET /handoff/status reports Phase blue and Uncertain false.
3. Find the current writer through the Service selector. After the first
   upgrade, the active cluster has a generated name. Change the strategy and
   image together.

   ```sh
   src=$(kubectl -n galpi get svc galpi-sql -o json | jq -er '.spec.selector["rhiza.mrchypark.dev/cluster-uid"]')
   writer=$(kubectl -n galpi get rhizaclusters -o json |
     jq -er --arg id "$src" '.items[] | select(.metadata.uid == $id) | .metadata.name')
   kubectl -n galpi patch rhizacluster "${writer:?}" --type=json -p "$(
     kubectl -n galpi get rhizacluster "$writer" -o json |
       jq -ce --arg id "$src" --arg next "${NEXT_IMAGE:?}" '
       [{op:"test",path:"/metadata/uid",value:$id},
        {op:"test",path:"/metadata/resourceVersion",value:.metadata.resourceVersion},
        {op:"add",path:"/metadata/annotations",value:((.metadata.annotations//{})+
          {"rhiza.mrchypark.dev/upgrade-strategy":"LiveBlueGreen"})},
        {op:"replace",path:"/spec/workload/podTemplate/spec/containers/0/image",value:$next}]'
   )"
   ```

4. Monitor Phase, Pending and InFlight. The gateway acknowledges drain only
   after admitted requests finish. An ambiguous mutation blocks acknowledgement.
   Investigate the original operation and operator state before recovery.
   Never forge an acknowledgement or replay a write automatically.
5. After Phase green, verify the Service endpoints and read back committed
   data. Route traffic back to galpi-sql. Wait for Pending and InFlight to
   reach zero before removing the gateway. Keep the handoff ConfigMap until
   the operator has completed the operation.

For a disposable workspace, forward the gateway Service to localhost:18164.
Run `python3 scripts/live-handoff-check.py http://127.0.0.1:18164 --seconds 85`
from the repository root. Start step 3 after the seed succeeds. Verify that
the run spans both phases and Queued increases. The script creates test
artifacts and checks their revisions and bodies. Delete the disposable
environment after the test.
