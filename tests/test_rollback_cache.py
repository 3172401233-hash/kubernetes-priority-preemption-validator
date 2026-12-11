import unittest

from kubernetes_priority_preemption_validator.scenarios import (
    run_clean_rollback_retry_scenario,
    run_partial_rollback_scenario,
)


class RollbackCacheTest(unittest.TestCase):
    def test_partial_rollback_restores_unaccepted_victim_and_keeps_terminating(self) -> None:
        result = run_partial_rollback_scenario()
        self.assertTrue(result["ok"], msg=[c for c in result["checks"] if not c["passed"]])
        coordinator = result["coordinator"]
        self.assertEqual(coordinator.validate_invariants(), [])
        snapshot = coordinator.snapshot()
        for scheduler_id in coordinator.caches.cache_ids():
            self.assertEqual(
                coordinator.caches.caches[scheduler_id].consistency_issues(snapshot),
                [],
            )

    def test_clean_rollback_clears_cache_and_new_generation_succeeds(self) -> None:
        result = run_clean_rollback_retry_scenario()
        self.assertTrue(result["ok"], msg=result["checks"])
        coordinator = result["coordinator"]
        self.assertEqual(coordinator.validate_invariants(), [])
        cache = coordinator.caches.caches["clean-cache"]
        self.assertEqual(cache.excluded_uids("node-clean"), [])
        self.assertEqual(coordinator.pods["high-clean"].status.value, "running")


if __name__ == "__main__":
    unittest.main()
