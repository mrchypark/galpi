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

- Rhiza operator and CRDs v0.38.0 or later.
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

## Recovery

Manual recovery request:

```sh
kubectl -n galpi annotate svc galpi-sql \
  "rhiza.mrchypark.dev/recover-source-uid=$uid" --overwrite
```

Automatic modes `"A"` and `"B"` start after sustained failure to verify
quorum for `GuardOnly.Policy.failureGraceSeconds`. The operator seals the
source archive, verifies a replacement `rhiza-dr-*` cluster, and updates the
Service selector. Preserve the source, Service, anchor ConfigMap, and
replacement cluster while resolving failures. GuardOnly supports fixed NoPVC
writers only; scaling, PVC clusters, and chained recovery are unsupported.

## Files

- `runtime-profile.example.json`: immutable runtime profile template.
- `guard-only-rbac.yaml`: guard controller and managed-host permissions.
- `rhizacluster.yaml`: 3-voter embedded Galpi cluster.
- `service.yaml`: independent client Service for recovery cutover.

