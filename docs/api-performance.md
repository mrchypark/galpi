# API storage performance

The `api-storage` Performance job records evidence. It does not set a timing regression gate, a maximum-concurrency claim, or a throughput SLO.

The job uses the same internal Docker network and proxy layout for S3, GCS, and Azure. All three providers use local Floci emulators. A separate runner container hosts the test process and the cloud proxy. Every provider request crosses one TCP proxy hop to its emulator on the isolated network. No host ports are published.

The HTTP client and all three Galpi/Rhiza voters share one process on one host. The cluster has three fixed members; reconfiguration is disabled. The runner tests `async` and `before-ack` durability. It sends one plaintext HTTP request at a time. Requests rotate across the three HTTP servers. Providers and durability modes rotate in order between rounds. The optional Galpi blob cache is disabled. SDK connections and filesystem page caches are warmed by the untimed case; they are not flushed between requests.

Each provider, durability mode, and round uses a fresh bucket and fresh Rhiza directories. SDK cleanup removes the bucket after its group finishes. This removes the old dataset before the next group. Emulator processes remain running, so JVM heap and filesystem cache effects can remain. The runner uses 1 MiB and 3 MiB bodies. It runs one warmup case for each size outside the recorded samples. It then records three rounds of five iterations for each operation and size.

The endpoint path uses the production handler, blob handler, and metrics wrapper. It covers full HTTP, native SDK body clients, Rhiza, and archive modes. Maintenance and GC are not measured. Each measured latency includes response consumption and integrity validation. Fixture payload generation is outside the timer. If a group fails, collection stops immediately and retains the partial JSONL evidence.

`metadata.json` records schema version 1, the source commit, the fixed full profile, cluster mode, three nodes, providers, durability modes, sizes, rounds, iterations, warmup count, one-request concurrency, disabled blob cache, and all 19 operations. It also records Go version, OS, architecture, CPU count, GOMAXPROCS, temporary directory, 30-second request timeout, and network description. The operations are `revision_write`, `revision_update`, `revision_retry`, `revision_read`, `operation_lookup`, `head`, `versions`, `artifact_list`, `blob_write`, `blob_retry`, `blob_read`, `blob_range`, `release_create`, `release_read`, `release_activate`, `rollback`, `active`, `history`, and `release_list`. `revision_update` advances the head of an existing artifact before current and historical retry validation. It transfers one logical body and expects HTTP 200. `samples.jsonl` records provider, durability, zero-based round and iteration, size, operation, elapsed time in nanoseconds, transferred bytes, HTTP status, and node. The expected status is 201 for `blob_write`, 206 for `blob_range`, and 200 for every other operation. The reporter rejects missing, duplicate, unknown, non-finite, or wrong-status samples.

The report gives empirical p50 and p95 latency. It uses nearest-rank p95. With 15 samples, p95 is the maximum observed sample. The small sample does not establish SLO confidence. It gives latency-derived serial requests per second as N divided by the sum of request durations. This is not sustained workload throughput because the request sequence includes different operations and work outside each timer. Data operations also show logical payload goodput in MiB per second. Every provider, mode, size, and operation has 15 recorded samples. The run has 3,420 recorded rows. The report compares S3, GCS, and Azure in columns for each main operation, then gives a full 19-operation table.

The artifact retains source metadata, emulator and network logs, the raw Go test log, JSON evidence, and the generated report. The emulator runs validate these endpoint paths. They do not prove production-cloud parity.

Run locally with isolated Docker emulators:

```sh
sh scripts/rhiza-cloud-contract.sh --performance api-performance-results
python3 scripts/api-performance-summary.py api-performance-results
```

Relevant pull requests and main pushes run the job automatically. Run the
Performance workflow manually with `gh workflow run performance.yml --ref main`.
Reports and raw evidence are retained for 30 days. Any response error, integrity
failure, missing sample, or cleanup failure fails the job.
