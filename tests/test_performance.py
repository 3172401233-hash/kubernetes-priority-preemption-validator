import unittest

from kubernetes_priority_preemption_validator.performance import (
    measure_wallclock_scheduling,
    percentile,
    run_modeled_slo,
)


class PerformanceTest(unittest.TestCase):
    def test_percentile_interpolation(self) -> None:
        self.assertEqual(percentile([1, 2, 3, 4], 0), 1)
        self.assertEqual(percentile([1, 2, 3, 4], 100), 4)
        self.assertAlmostEqual(percentile([1, 2, 3, 4], 50), 2.5)

    def test_modeled_slo_gates(self) -> None:
        result = run_modeled_slo()
        self.assertGreaterEqual(result["throughput_ratio"], 0.80)
        self.assertLessEqual(result["p99_ratio"], 1.15)
        self.assertTrue(result["slo"]["passed"])

    def test_wallclock_probe_is_healthy(self) -> None:
        result = measure_wallclock_scheduling(operations=128, repetitions=1)
        self.assertTrue(result["smoke_passed"])
        self.assertEqual(result["critical_violations"], [])
        self.assertLess(result["safe_total_wall_ms"], 5000.0)


if __name__ == "__main__":
    unittest.main()
