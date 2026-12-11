import unittest

from kubernetes_priority_preemption_validator.stress import run_concurrency_stress


class ConcurrencyStressTest(unittest.TestCase):
    def test_small_real_thread_race_is_serialized(self) -> None:
        result = run_concurrency_stress(cases=4, threads=4)
        self.assertTrue(result["ok"], msg=result["violations"])
        self.assertEqual(result["successful_commits"], 4)
        self.assertEqual(result["rejected_commits"], 12)
        self.assertLess(result["duration_ms"], 5000.0)


if __name__ == "__main__":
    unittest.main()
