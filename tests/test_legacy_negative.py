import unittest

from kubernetes_priority_preemption_validator.legacy import run_legacy_incident


class LegacyNegativeControlTest(unittest.TestCase):
    def test_legacy_engine_reproduces_all_failure_classes(self) -> None:
        result = run_legacy_incident()
        self.assertTrue(result["reproduced"])
        codes = {item["code"] for item in result["violations"]}
        self.assertIn("DUPLICATE_TERMINATION_REQUEST", codes)
        self.assertIn("DUPLICATE_RELEASED_CAPACITY", codes)
        self.assertIn("TERMINATING_POD_COUNTED_AVAILABLE", codes)
        self.assertIn("STALE_CACHE_EXCLUSION_AFTER_ROLLBACK", codes)
        self.assertIn("CROSS_CYCLE_PLAN_INPUT", codes)
        self.assertEqual(result["duplicate_terminations"], {"low-1": 2, "low-2": 2})
        self.assertIn("fail-v1", result["stale_cache_after_rollback"])
        self.assertIn("fail-v2", result["stale_cache_after_rollback"])


if __name__ == "__main__":
    unittest.main()
