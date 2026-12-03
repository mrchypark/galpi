import importlib.util
import json
import os
import subprocess
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("api_performance_summary", Path(__file__).with_name("api-performance-summary.py"))
reporter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(reporter)


def metadata():
    return {"schema_version": 1, "source_commit": "abc123", "profile": "full", "rhiza_mode": "cluster", "nodes": 3, "providers": list(reporter.PROVIDERS), "durabilities": list(reporter.DURABILITIES), "sizes_bytes": list(reporter.SIZES), "rounds": 3, "iterations": 5, "warmup_iterations": 1, "concurrency": 1, "blob_cache_bytes": 0, "operations": list(reporter.OPERATIONS)}


def samples():
    rows = []
    for provider in reporter.PROVIDERS:
        for durability in reporter.DURABILITIES:
            for size in reporter.SIZES:
                for round_number in reporter.ROUNDS:
                    for iteration in reporter.ITERATIONS:
                        for operation in reporter.OPERATIONS:
                            body = size if operation in reporter.BODY_OPERATIONS else 65536 if operation == "blob_range" else 0
                            rows.append({"provider": provider, "durability": durability, "round": round_number, "iteration": iteration, "size_bytes": size, "operation": operation, "elapsed_ns": 10_000_000 + iteration, "bytes_transferred": body, "status": reporter.EXPECTED_STATUS[operation], "node": iteration % 3 + 1})
    return rows


class APIPerformanceSummaryTest(unittest.TestCase):
    def write_evidence(self, rows):
        tempdir = tempfile.TemporaryDirectory()
        directory = Path(tempdir.name)
        (directory / "metadata.json").write_text(json.dumps(metadata()))
        (directory / "samples.jsonl").write_text("\n".join(json.dumps(row) for row in rows) + "\n")
        return tempdir, directory

    def test_harness_rejects_symlink_output_before_overwriting_evidence(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            existing = root / "existing"
            existing.mkdir()
            evidence = existing / "artifact-api-performance-environment.log"
            evidence.write_text("preserve-existing-evidence")
            output = root / "output"
            output.symlink_to(existing, target_is_directory=True)
            script = Path(__file__).with_name("rhiza-cloud-contract.sh")
            env = dict(os.environ, ARTIFACT_TEST_DOCKER_CONTEXT="galpi-output-guard-nonexistent-context", ARTIFACT_TEST_GOARCH="")
            result = subprocess.run(["sh", str(script), "--performance", str(output)], env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("must not be a symbolic link", result.stdout)
            self.assertEqual(evidence.read_text(), "preserve-existing-evidence")
            self.assertEqual(sorted(p.name for p in existing.iterdir()), [evidence.name])

    def test_writes_stats_and_report(self):
        tempdir, directory = self.write_evidence(samples())
        self.addCleanup(tempdir.cleanup)
        reporter.main([str(directory)])
        result = json.loads((directory / "results.json").read_text())
        key = "async/1048576/S3/blob_write"
        self.assertEqual(result["stats"][key]["sample_count"], 15)
        self.assertIn("body_mib_per_second", result["stats"][key])
        self.assertIn("All operations", (directory / "summary.md").read_text())

    def test_rejects_incomplete_duplicate_bad_bytes_and_invalid_numbers(self):
        cases = []
        complete = samples()
        cases.append(complete[:-1])
        duplicate = complete[:]
        duplicate[-1] = dict(duplicate[0])
        cases.append(duplicate)
        status = complete[:]
        status[0] = dict(status[0], status=500)
        cases.append(status)
        bytes_wrong = complete[:]
        bytes_wrong[0] = dict(bytes_wrong[0], bytes_transferred=0)
        cases.append(bytes_wrong)
        infinite = complete[:]
        infinite[0] = dict(infinite[0], elapsed_ns=float("inf"))
        cases.append(infinite)
        boolean_key = complete[:]
        boolean_key[0] = dict(boolean_key[0], node=True)
        cases.append(boolean_key)
        float_key = complete[:]
        float_key[0] = dict(float_key[0], node=1.0)
        cases.append(float_key)
        for rows in cases:
            with self.subTest(rows=len(rows)):
                tempdir, directory = self.write_evidence(rows)
                self.addCleanup(tempdir.cleanup)
                with self.assertRaises(ValueError):
                    reporter.main([str(directory)])

    def test_keeps_durability_modes_separate_and_calculates_payload_rate(self):
        all_samples = samples()
        result = reporter.summarize(all_samples)
        async_key = "async/1048576/S3/blob_write"
        strict_key = "before-ack/1048576/S3/blob_write"
        self.assertIn(async_key, result)
        self.assertIn(strict_key, result)
        expected_seconds = sum(10_000_000 + iteration for iteration in reporter.ITERATIONS) * 3 / 1_000_000_000
        self.assertAlmostEqual(result[async_key]["latency_derived_serial_requests_per_second"], 15 / expected_seconds)
        self.assertAlmostEqual(result[async_key]["body_mib_per_second"], 15 / expected_seconds)


if __name__ == "__main__":
    unittest.main()
