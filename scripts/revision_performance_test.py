import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location("performance", Path(__file__).with_name("revision-performance.py"))
performance = importlib.util.module_from_spec(spec)
spec.loader.exec_module(performance)


class RevisionPerformanceTest(unittest.TestCase):
    def test_parse_requires_actual_benchmark_and_expected_iterations(self):
        name = "BenchmarkRevisionBodyStaging/3MiB"
        line = f"{name}-1 30 123.5 ns/op 42.00 MB/s 33680 B/op 18 allocs/op\n"
        self.assertEqual(performance.parse_benchmark(line, name, 30)["ns_per_op"], 123.5)
        for invalid in ("PASS\n", line + line, line.replace("30 123", "3 123"), line.replace("123.5", "NaN"), line.replace("123.5", "0"), line.replace(" 18 allocs/op", "")):
            with self.subTest(output=invalid), self.assertRaises(ValueError):
                performance.parse_benchmark(invalid, name, 30)

    def test_plan_balances_order_and_pairs_every_size(self):
        planned = list(performance.plan())
        self.assertEqual(len(planned), 8 * 3 * 2)
        for round_number in range(8):
            for size in (1, 3, 16):
                methods = [m for r, s, m in planned if r == round_number and s == size]
                self.assertEqual(methods, ["json", "binary"] if round_number % 2 == 0 else ["binary", "json"])

    def test_summary_uses_paired_ratios_and_rejects_missing_samples(self):
        samples = []
        for r, json_time, binary_time in ((0, 100, 10), (1, 20, 10)):
            for method, duration in (("json", json_time), ("binary", binary_time)):
                samples.append(dict(round=r, size_mib=1, method=method, ns_per_op=duration, bytes_per_op=32, allocs_per_op=1))
        result = performance.summarize(samples, rounds=2, sizes=(1,))[0]
        self.assertEqual(result["paired_json_over_binary"]["median"], 6)
        self.assertAlmostEqual(result["paired_json_over_binary"]["p10"], 2.8)
        for invalid in (samples[:-1], samples + samples[:1]):
            with self.assertRaises(ValueError):
                performance.summarize(invalid, rounds=2, sizes=(1,))


if __name__ == "__main__":
    unittest.main()
