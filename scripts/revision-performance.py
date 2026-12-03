#!/usr/bin/env python3
"""Run paired revision-body benchmarks; retain raw evidence and a summary."""
import json
import math
import os
from pathlib import Path
import platform
import re
import shlex
import statistics
import subprocess
import sys
import tempfile

ROUNDS = 8
ITERATIONS = 30
SIZES = (1, 3, 16)
BENCHMARKS = {
    "json": "BenchmarkRevisionJSONDecodeBaseline",
    "binary": "BenchmarkRevisionBodyStaging",
}


def parse_benchmark(output, name, iterations):
    matches = re.findall(r"^" + re.escape(name) + r"(?:-\d+)?\s+(\d+)\s+(.+)$", output, re.M)
    if len(matches) != 1 or int(matches[0][0]) != iterations:
        raise ValueError(f"expected exactly one {name} result with {iterations} iterations")
    fields = matches[0][1].split()
    if len(fields) % 2:
        raise ValueError("incomplete benchmark metrics")
    metrics = {fields[i + 1]: float(fields[i]) for i in range(0, len(fields), 2)}
    for unit in ("ns/op", "B/op", "allocs/op"):
        if unit not in metrics or not math.isfinite(metrics[unit]) or metrics[unit] < 0:
            raise ValueError(f"missing or invalid {unit}")
    if metrics["ns/op"] == 0:
        raise ValueError("zero benchmark time")
    return {"ns_per_op": metrics["ns/op"], "bytes_per_op": metrics["B/op"], "allocs_per_op": metrics["allocs/op"]}


def plan(rounds=ROUNDS, sizes=SIZES):
    for round_number in range(rounds):
        for size in sizes:
            order = ("json", "binary") if round_number % 2 == 0 else ("binary", "json")
            for method in order:
                yield round_number, size, method


def distribution(values):
    ordered = sorted(values)
    def percentile(q):
        position = (len(ordered) - 1) * q
        low, high = math.floor(position), math.ceil(position)
        return ordered[low] + (ordered[high] - ordered[low]) * (position - low)
    return {"median": statistics.median(ordered), "p10": percentile(0.1), "p90": percentile(0.9)}


def summarize(samples, rounds=ROUNDS, sizes=SIZES):
    indexed = {(s["round"], s["size_mib"], s["method"]): s for s in samples}
    if len(indexed) != len(samples) or len(samples) != rounds * len(sizes) * 2:
        raise ValueError("duplicate or incomplete benchmark samples")
    results = []
    for size in sizes:
        result = {"size_mib": size}
        for method in BENCHMARKS:
            selected = [indexed[(r, size, method)] for r in range(rounds)]
            result[method] = {metric: distribution([s[metric] for s in selected]) for metric in ("ns_per_op", "bytes_per_op", "allocs_per_op")}
        result["paired_json_over_binary"] = distribution([
            indexed[(r, size, "json")]["ns_per_op"] / indexed[(r, size, "binary")]["ns_per_op"]
            for r in range(rounds)
        ])
        results.append(result)
    return results


def run_benchmark(binary, directory, label, method, size, iterations, env):
    name = f"{BENCHMARKS[method]}/{size}MiB"
    command = [str(binary), "-test.run=^$", f"-test.bench=^{BENCHMARKS[method]}$/^{size}MiB$", f"-test.benchtime={iterations}x", "-test.count=1"]
    result = subprocess.run(command, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    logfile = directory / f"{label}-{method}-{size}MiB.log"
    logfile.write_text("$ " + shlex.join(command) + "\n" + result.stdout)
    if result.returncode:
        raise RuntimeError(f"benchmark failed; see {logfile}")
    return parse_benchmark(result.stdout, name, iterations)


def main():
    directory = Path(sys.argv[1] if len(sys.argv) > 1 else "performance-results").resolve()
    directory.mkdir(parents=True, exist_ok=False)
    env = dict(os.environ, GOMAXPROCS="1", GOGC="100")
    cpuinfo = Path("/proc/cpuinfo")
    cpu = next((line.split(":", 1)[1].strip() for line in cpuinfo.read_text().splitlines() if line.startswith(("model name", "Hardware"))), "unknown") if cpuinfo.exists() else platform.processor()
    filesystem = subprocess.run(["df", "-T", tempfile.gettempdir()], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    metadata = {
        "source_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "working_tree_clean": not subprocess.check_output(["git", "status", "--porcelain"]),
        "go_version": subprocess.check_output(["go", "version"], text=True).strip(),
        "system": platform.platform(), "cpu": cpu, "cpu_count": os.cpu_count(),
        "gomaxprocs": 1, "gogc": 100, "rounds": ROUNDS, "iterations": ITERATIONS,
        "temp_directory": tempfile.gettempdir(), "temp_filesystem": filesystem.stdout,
        "load_before_build": os.getloadavg(),
    }
    (directory / "environment.json").write_text(json.dumps(metadata, indent=2) + "\n")
    binary = directory / "artifact-performance.test"
    with (directory / "build.log").open("w") as logfile:
        subprocess.run(["go", "test", "-c", "-o", str(binary), "./internal/artifact"], check=True, stdout=logfile, stderr=subprocess.STDOUT)
    try:
        for size in SIZES:
            for method in BENCHMARKS:
                run_benchmark(binary, directory, "warmup", method, size, 3, env)
        samples = []
        for round_number, size, method in plan():
            load = os.getloadavg()
            sample = run_benchmark(binary, directory, f"round-{round_number + 1:02d}", method, size, ITERATIONS, env)
            samples.append(dict(sample, round=round_number, size_mib=size, method=method, load_before=load))
            print(f"round={round_number + 1} size={size}MiB method={method} ms/op={sample['ns_per_op'] / 1e6:.3f}", flush=True)
        results = summarize(samples)
        report = {"environment": metadata, "results": results, "samples": samples}
        (directory / "results.json").write_text(json.dumps(report, indent=2) + "\n")
        lines = ["# Revision body performance", "", f"Source: `{metadata['source_commit']}`. {ROUNDS} alternating pairs, {ITERATIONS} operations per sample; GOMAXPROCS=1, GOGC=100.", "", "Times are median [p10–p90] in ms per logical body. Ratio is JSON time / binary time per pair; values above 1 favor binary.", "", "| Body | JSON decode + hash | Binary stage + hash | Paired ratio | JSON / binary allocation |", "| --- | ---: | ---: | ---: | ---: |"]
        for result in results:
            timing = []
            for method in BENCHMARKS:
                stats = result[method]["ns_per_op"]
                timing.append(f"{stats['median']/1e6:.3f} [{stats['p10']/1e6:.3f}–{stats['p90']/1e6:.3f}]")
            ratio = result["paired_json_over_binary"]
            allocation = " / ".join(f"{result[m]['bytes_per_op']['median']/1024:.1f} KiB" for m in BENCHMARKS)
            lines.append(f"| {result['size_mib']} MiB | {timing[0]} | {timing[1]} | {ratio['median']:.2f}× [{ratio['p10']:.2f}–{ratio['p90']:.2f}] | {allocation} |")
        lines += ["", "Scope: prebuilt identical logical input; JSON encoding is excluded. Binary staging uses a fresh ordinary temporary file without fsync, matching the implementation. Hashing and cleanup are included. JSON wire size is larger by design.", "", "These are component measurements, not complete HTTP, SDK, Rhiza, archive durability, or production-cloud latency. Page cache and runner contention can affect time. Compare paired results within a run; this job records measurements and does not fail on an arbitrary timing threshold."]
        (directory / "summary.md").write_text("\n".join(lines) + "\n")
        print("\n".join(lines), flush=True)
    finally:
        binary.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
