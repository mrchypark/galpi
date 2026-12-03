# v0.4.0 performance checks

Measured on 2026-12-03 with Go 1.27.4 on an Apple M3 (darwin/arm64).
These are local component benchmarks. They exclude object-storage network
latency, concurrent HTTP traffic, and total process RSS.

## Revision body allocation

Run the two paths with the same generated payload sizes:

```sh
go test ./internal/artifact -run '^$' \
  -bench '^BenchmarkRevision(BodyStaging|JSONDecodeBaseline)$' \
  -benchtime=3x -count=3
```

The baseline decodes the replaced JSON/base64 body representation and computes
SHA-256. The new path writes binary bytes to a temporary file and computes
SHA-256 during the copy. Request construction is outside the measured work.

| Body | JSON decode and hash | Binary staging and hash |
| --- | ---: | ---: |
| 1 MiB | 5,244,152–5,244,688 B/op | 33,680–33,696 B/op |
| 16 MiB | 83,888,042–83,888,280 B/op | 33,680 B/op |

Staging allocation stays approximately 33 KiB as the body grows. This measures
the staging function, not the complete request. MIME parsing and provider SDKs
have additional bounded buffers. Temporary disk use still grows with body size.

## Generation reference lookup

```sh
go test ./internal/artifact -run '^$' \
  -bench '^BenchmarkGenerationReferenceAudit$' -benchtime=1x -count=3
```

With 1,024 history entries, full validation allocated 1,969,320–2,185,936 B/op.
A validated, unchanged reference epoch allocated 6,504–6,952 B/op. Mutation or
corruption invalidates the shortcut and requires another full validation.

## Interpretation

Host load averages exceeded 100 during these runs. Timing varied substantially,
so these measurements do not establish a throughput improvement, production
latency, or the absence of a latency regression. The supported result is bounded
body-staging allocation and lower allocation for an unchanged reference epoch.

The isolated Floci contract exercises actual S3, GCS, and Azure SDKs, including
streamed bodies, immutable-write collisions, and archive recovery. Emulator
results do not establish production-cloud parity. See
[the service limits](artifact-service.md) for temporary-disk capacity and
concurrency settings.

## CI revision-body comparison

The [Performance workflow](../.github/workflows/performance.yml) records a
component comparison on GitHub-hosted Ubuntu runners. It uses the Go version
declared in `go.mod`,
`GOMAXPROCS=1`, `GOGC=100`, eight alternating paired rounds, and 30 iterations
per measurement. Each path receives the same prebuilt deterministic logical
body (1 MiB, 3 MiB, or 16 MiB), and validates its SHA-256 result. JSON encoding
is outside the timed baseline; binary staging creates and closes a temporary
file for each iteration without `fsync`.

The workflow retains raw logs, environment details, source commit, summary,
and wall-time and allocation measurements. Its summary reports median, p10, p90,
and the paired speed ratio. It has no timing pass or fail threshold while
history is collected. Test and runner errors fail the workflow.

These results compare local component work under the recorded CI runner
conditions. They do not measure full-service latency, durable-write latency,
object-storage or cloud-provider behavior, concurrency scaling, or production
throughput.

Run it manually from `main` with:

```sh
gh workflow run performance.yml --ref main
```

The Performance workflow also measures the [full API with HA Rhiza and all three
object-storage adapters](api-performance.md) in its separate `api-storage` job.
