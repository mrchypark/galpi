# Artifact chart

This chart runs one Galpi replica and exposes its direct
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
artifact container uses this trust bundle. The Rhiza directory is an
`emptyDir`, so object storage must contain all durable Rhiza state.

`ARTIFACT_LISTEN` is `0.0.0.0:<artifact.port>`. The first startup after a
journal upgrade validates and compacts legacy records. Set
`startupProbe.failureThreshold` and `startupProbe.periodSeconds` for the
expected migration time; their defaults allow approximately three minutes.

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
