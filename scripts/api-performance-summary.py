#!/usr/bin/env python3
"""Validate API storage performance evidence and write a compact report."""
import json
import math
import sys
from pathlib import Path

PROVIDERS = ("S3", "GCS", "AZURE")
DURABILITIES = ("async", "before-ack")
SIZES = (1048576, 3145728)
ROUNDS = range(3)
ITERATIONS = range(5)
OPERATIONS = (
    "revision_write", "revision_update", "revision_retry", "revision_read", "operation_lookup",
    "head", "versions", "artifact_list",
    "blob_write", "blob_retry", "blob_read", "blob_range",
    "collection_upsert", "collection_get", "collection_list",
    "collection_blob_write", "collection_blob_read", "artifact_blob_ref_write",
    "release_create", "release_read", "release_activate", "rollback", "active", "history", "release_list",
    "metrics", "readyz",
)
MAIN_OPERATIONS = (
    "revision_write", "revision_update", "revision_read", "blob_write", "blob_read", "blob_range",
    "collection_blob_write", "artifact_blob_ref_write", "release_activate", "rollback", "history",
)
EXPECTED_STATUS = {operation: 200 for operation in OPERATIONS}
EXPECTED_STATUS.update(blob_write=201, collection_blob_write=201, blob_range=206)
BODY_OPERATIONS = {
    "revision_write", "revision_update", "revision_retry", "revision_read", "operation_lookup",
    "blob_write", "blob_retry", "blob_read", "collection_blob_write", "collection_blob_read",
}


def fail(message):
    raise ValueError(message)


def require_exact(value, expected, name):
    if isinstance(expected, int) and (isinstance(value, bool) or not isinstance(value, int)):
        fail(f"metadata {name} must be an integer")
    if value != expected:
        fail(f"metadata {name} must be {expected!r}")


def read_metadata(directory):
    try:
        metadata = json.loads((directory / "metadata.json").read_text())
    except (OSError, json.JSONDecodeError) as error:
        fail(f"cannot read metadata.json: {error}")
    if not isinstance(metadata, dict):
        fail("metadata must be an object")
    require_exact(metadata.get("schema_version"), 1, "schema_version")
    if not isinstance(metadata.get("source_commit"), str) or not metadata["source_commit"]:
        fail("metadata source_commit must be a non-empty string")
    require_exact(metadata.get("profile"), "full", "profile")
    require_exact(metadata.get("rhiza_mode"), "cluster", "rhiza_mode")
    require_exact(metadata.get("nodes"), 3, "nodes")
    require_exact(metadata.get("providers"), list(PROVIDERS), "providers")
    require_exact(metadata.get("durabilities"), list(DURABILITIES), "durabilities")
    require_exact(metadata.get("sizes_bytes"), list(SIZES), "sizes_bytes")
    require_exact(metadata.get("rounds"), 3, "rounds")
    require_exact(metadata.get("iterations"), 5, "iterations")
    require_exact(metadata.get("warmup_iterations"), 1, "warmup_iterations")
    require_exact(metadata.get("concurrency"), 1, "concurrency")
    require_exact(metadata.get("blob_cache_bytes"), 0, "blob_cache_bytes")
    require_exact(metadata.get("operations"), list(OPERATIONS), "operations")
    return metadata


def positive_integer(value, name):
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        fail(f"{name} must be a positive integer")


def exact_integer(value, expected, name):
    if isinstance(value, bool) or not isinstance(value, int) or value != expected:
        fail(f"{name} must be integer {expected}")


def expected_bytes(operation, size):
    if operation in BODY_OPERATIONS:
        return size
    if operation == "blob_range":
        return 65536
    return 0


def read_samples(directory):
    path = directory / "samples.jsonl"
    try:
        lines = path.read_text().splitlines()
    except OSError as error:
        fail(f"cannot read samples.jsonl: {error}")
    expected = {
        (provider, durability, round_number, iteration, size, operation)
        for provider in PROVIDERS for durability in DURABILITIES
        for round_number in ROUNDS for iteration in ITERATIONS
        for size in SIZES for operation in OPERATIONS
    }
    samples = []
    seen = set()
    for line_number, line in enumerate(lines, 1):
        try:
            sample = json.loads(line)
        except json.JSONDecodeError as error:
            fail(f"samples.jsonl line {line_number}: {error}")
        if not isinstance(sample, dict):
            fail(f"samples.jsonl line {line_number} must be an object")
        key = tuple(sample.get(field) for field in ("provider", "durability", "round", "iteration", "size_bytes", "operation"))
        if key not in expected:
            fail(f"samples.jsonl line {line_number} has an unknown group: {key!r}")
        if key in seen:
            fail(f"samples.jsonl line {line_number} duplicates group: {key!r}")
        seen.add(key)
        exact_integer(sample.get("round"), key[2], f"samples.jsonl line {line_number} round")
        exact_integer(sample.get("iteration"), key[3], f"samples.jsonl line {line_number} iteration")
        exact_integer(sample.get("size_bytes"), key[4], f"samples.jsonl line {line_number} size_bytes")
        positive_integer(sample.get("elapsed_ns"), f"samples.jsonl line {line_number} elapsed_ns")
        exact_integer(sample.get("status"), EXPECTED_STATUS[key[-1]], f"samples.jsonl line {line_number} status")
        if type(sample.get("node")) is not int or sample.get("node") not in (1, 2, 3):
            fail(f"samples.jsonl line {line_number} node must be integer 1, 2, or 3")
        bytes_transferred = sample.get("bytes_transferred")
        exact_integer(bytes_transferred, expected_bytes(key[-1], key[4]), f"samples.jsonl line {line_number} bytes_transferred")
        samples.append(sample)
    missing = expected - seen
    if missing:
        fail(f"samples.jsonl is incomplete: {len(missing)} required samples are missing")
    if len(samples) != len(expected):
        fail("samples.jsonl has an unexpected sample count")
    return samples


def percentile(values, quantile):
    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * quantile) - 1)]


def stats(samples):
    durations = [sample["elapsed_ns"] for sample in samples]
    total_duration = sum(durations)
    transferred = sum(sample["bytes_transferred"] for sample in samples)
    result = {
        "sample_count": len(samples),
        "p50_ns": percentile(durations, 0.50),
        "p95_ns": percentile(durations, 0.95),
        "latency_derived_serial_requests_per_second": len(samples) * 1_000_000_000 / total_duration,
    }
    if transferred:
        result["body_mib_per_second"] = transferred * 1_000_000_000 / total_duration / (1024 * 1024)
    return result


def summarize(samples):
    grouped = {}
    for sample in samples:
        key = (sample["durability"], sample["size_bytes"], sample["provider"], sample["operation"])
        grouped.setdefault(key, []).append(sample)
    result = {}
    for durability in DURABILITIES:
        for size in SIZES:
            for provider in PROVIDERS:
                for operation in OPERATIONS:
                    key = (durability, size, provider, operation)
                    values = grouped.get(key, [])
                    if len(values) != 15:
                        fail(f"{key!r} must have exactly 15 samples")
                    result["/".join(map(str, key))] = stats(values)
    return result


def metric_text(stat):
    body = stat.get("body_mib_per_second")
    body_text = f", {body:.2f} MiB/s" if body is not None else ""
    return f"{stat['p50_ns'] / 1e6:.2f}/{stat['p95_ns'] / 1e6:.2f} ms, {stat['latency_derived_serial_requests_per_second']:.2f} latency-derived req/s{body_text}"


def markdown(metadata, result):
    lines = [
        "# API storage performance",
        "",
        f"Source: `{metadata['source_commit']}`. Three rounds and five recorded iterations give 15 samples per provider, durability mode, size, and operation.",
        "One HTTP request is in flight at a time. Latency-derived req/s is N divided by the sum of request durations. It is not sustained throughput, a maximum-concurrency claim, or an SLO.",
        "p95 uses nearest rank. With 15 samples, p95 is the maximum observed sample. The small sample does not establish SLO confidence.",
        "",
    ]
    for durability in DURABILITIES:
        for size in SIZES:
            lines += [f"## {durability} — {size // 1048576} MiB", "", "Main operations: p50/p95 latency, latency-derived request rate, and logical payload goodput where a body transfers.", "", "| Operation | S3 | GCS | AZURE |", "| --- | --- | --- | --- |"]
            for operation in MAIN_OPERATIONS:
                cells = [metric_text(result["/".join(map(str, (durability, size, provider, operation)))]) for provider in PROVIDERS]
                lines.append(f"| {operation} | " + " | ".join(cells) + " |")
            lines += ["", "All operations", "", "| Provider | Operation | Samples | p50 ms | p95 ms | Latency-derived req/s | Logical payload MiB/s |", "| --- | --- | ---: | ---: | ---: | ---: | ---: |"]
            for provider in PROVIDERS:
                for operation in OPERATIONS:
                    stat = result["/".join(map(str, (durability, size, provider, operation)))]
                    body = "—" if "body_mib_per_second" not in stat else f"{stat['body_mib_per_second']:.2f}"
                    lines.append(f"| {provider} | {operation} | {stat['sample_count']} | {stat['p50_ns'] / 1e6:.2f} | {stat['p95_ns'] / 1e6:.2f} | {stat['latency_derived_serial_requests_per_second']:.2f} | {body} |")
            lines.append("")
    lines += ["The emulator endpoints exercise HTTP, SDK, Rhiza, and archive paths. They do not establish production-cloud parity."]
    return "\n".join(lines) + "\n"


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) > 1:
        raise SystemExit("usage: api-performance-summary.py [results-directory]")
    directory = Path(argv[0] if argv else "api-performance-results")
    metadata = read_metadata(directory)
    samples = read_samples(directory)
    result = summarize(samples)
    (directory / "results.json").write_text(json.dumps({"metadata": metadata, "stats": result}, indent=2) + "\n")
    (directory / "summary.md").write_text(markdown(metadata, result))


if __name__ == "__main__":
    main()
