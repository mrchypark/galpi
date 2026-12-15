# Operator-managed embedded Galpi

This directory contains example manifests for running Galpi as an embedded
application inside the Rhiza operator's managed HA cluster (Rhiza v0.38.0 or
later), including embedded GuardOnly recovery. The Galpi Helm chart in
`deploy/charts/galpi` deploys direct local or cluster mode and does not
install this topology.

## Storage version requirement

Rhiza v0.38.0 uses a breaking storage format. Use a fresh object-store prefix
and a fresh local data directory. Do not reuse pre-v0.38 WALs, checkpoints, or
archives. The operator refuses mismatched formats. An existing direct
deployment must stay on the previous Galpi release or export its data
logically with the old binary before starting a fresh v0.38 deployment.

## Prerequisites

- Rhiza operator and CRDs v0.38.0 or later, installed in the same namespace
  as the `RhizaCluster` (the examples use `galpi`). The Rhiza operator chart
  watches only its release namespace:

  ```sh
  helm install rhiza <rhiza-operator-chart> -n galpi --create-namespace --wait
  ```

  Multi-namespace installs need their own watch configuration and RBAC in each
  target namespace, and `guard-only-rbac.yaml` subjects must name the
  operator ServiceAccount in that namespace. This guide keeps the operator,
  CR, profile Secret, and Service in one namespace.
- An S3, GCS, or Azure object store that supports conditional HEAD updates.
- Galpi and Rhiza operator images pinned by digest.
- A dedicated namespace and a network policy that allows
  `/recovery/probe` on the application HTTP port only from operator Pods.
  The probe sends the admin bearer over cluster HTTP.
- The base operator RBAC from the Rhiza Helm chart or Kustomize overlay.
  `guard-only-rbac.yaml` is the namespace-local supplement.

## Install

1. Copy `runtime-profile.example.json` outside the repository and replace
   every placeholder. Keep `EmbeddedRuntime: true`, omit
   `GuardOnly.SQLSecret`, and use the identical Galpi image digest for
   `GuardOnly.WriterImage` and the CR container. Create the immutable Secret:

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
   `failureGraceSeconds`. Enable automatic modes only after validating the
   probe path.
4. Create the independent Service with the CR's actual UID. Keep the Service
   and its UID for the life of the cluster.

   ```sh
   uid=$(kubectl -n galpi get rhizacluster galpi -o jsonpath='{.metadata.uid}')
   sed "s|<cluster-uid>|$uid|g" service.yaml | kubectl apply -f -
   ```

5. Verify the guarded contract:
   - Pods carry `RHIZA_GENERATION_GUARD=before-ack-guard-v1`.
   - With `automaticRecovery` set to `"A"` or `"B"`, the `galpi-sql`
     Service receives `rhiza.mrchypark.dev/embedded-guard-armed` after
     authenticated probes confirm quorum.
   - `GET /recovery/probe` without operator authentication returns 403.
   - Writes and linearizable reads through `galpi-sql` succeed.
   - `POST /api/v1/maintenance/peers/<peer>/recover` returns 409. Operator-
     managed clusters use operator recovery instead of peer recovery.

## Recovery

### Manual request

Retrieve the current source UID immediately before the request and check the
annotation value. An empty or stale UID does not request recovery.

```sh
uid=$(kubectl -n galpi get rhizacluster galpi -o jsonpath='{.metadata.uid}')
test -n "$uid" || exit 1
kubectl -n galpi annotate svc galpi-sql \
  "rhiza.mrchypark.dev/recover-source-uid=$uid" --overwrite
kubectl -n galpi get svc galpi-sql \
  -o jsonpath='{.metadata.annotations.rhiza\.mrchypark\.dev/recover-source-uid}{"\n"}'
```

Automatic modes `"A"` and `"B"` start after sustained failure to verify
quorum for `GuardOnly.Policy.failureGraceSeconds`. They can also trigger when
the operator is network-isolated from healthy voters. A restrictive
NetworkPolicy on `/recovery/probe` can therefore cause an irreversible seal.

### After recovery starts

- A seal cannot be rolled back. Never redirect traffic back to the sealed
  source or clear the reservation.
- Preserve the source cluster, `galpi-sql` Service, anchor ConfigMap,
  reservation, and replacement `rhiza-dr-*` cluster while resolving failures.
  Restore missing permissions or connectivity and let the same operation
  reconcile.
- Verify the Service selector points to the replacement CR UID and generation
  `0`, application readback through `galpi-sql` returns the pre-recovery
  data, and direct writes to the sealed source are rejected.
- If the Service is lost after sealing, recreate it under the same name with
  the original source selector and recovery annotation. The controller
  resumes only the original verified seal and reserved target:

  ```sh
  uid=$(kubectl -n galpi get rhizacluster galpi -o jsonpath='{.metadata.uid}')
  test -n "$uid" || exit 1
  kubectl -n galpi apply -f - <<EOF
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
- GuardOnly supports fixed NoPVC writers only; scaling, PVC clusters, and
  chained recovery are unsupported.

## Files

- `runtime-profile.example.json`: immutable runtime profile template.
- `guard-only-rbac.yaml`: guard controller and managed-host permissions.
- `rhizacluster.yaml`: 3-voter embedded Galpi cluster.
- `service.yaml`: independent client Service for recovery cutover.

