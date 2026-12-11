import unittest

from kubernetes_priority_preemption_validator.coordinator import PreemptionCoordinator
from kubernetes_priority_preemption_validator.errors import (
    PreemptionConflict,
    StaleSnapshotError,
)
from kubernetes_priority_preemption_validator.models import (
    MemoryLimits,
    Node,
    Pod,
    PodStatus,
    Resource,
)
from kubernetes_priority_preemption_validator.planner import select_victims
from kubernetes_priority_preemption_validator.scenarios import run_primary_scenario


class PrimaryScenarioTest(unittest.TestCase):
    def test_primary_race_scenario_passes_all_checks(self) -> None:
        result = run_primary_scenario()
        self.assertTrue(result["ok"], msg=result["checks"])
        self.assertEqual(
            sum(check["passed"] for check in result["checks"]),
            len(result["checks"]),
        )
        self.assertLessEqual(result["summary"]["convergence_ms"], 5000)
        coordinator = result["coordinator"]
        self.assertEqual(coordinator.validate_invariants(), [])


class GenerationFenceTest(unittest.TestCase):
    def _coordinator(self) -> PreemptionCoordinator:
        coordinator = PreemptionCoordinator(MemoryLimits())
        coordinator.add_node(Node("node-a", Resource(2000, 2048)))
        for uid in ("v1", "v2"):
            coordinator.add_pod(Pod(
                uid=uid, name=uid, priority=10, cpu_millis=1000, memory_mib=1024,
                node_id="node-a", status=PodStatus.RUNNING,
            ))
        coordinator.add_pod(Pod(
            uid="high", name="high", priority=100, cpu_millis=2000, memory_mib=2048,
            status=PodStatus.PENDING, generation=1,
        ))
        return coordinator

    def test_stale_commit_is_rejected_without_state_change(self) -> None:
        coordinator = self._coordinator()
        snapshot = coordinator.snapshot()
        plan = select_victims(
            snapshot, coordinator.pods["high"].view(), "scheduler-old",
            target_node_id="node-a", generation=1,
        )
        first = coordinator.commit_plan(plan)
        with self.assertRaises(StaleSnapshotError):
            coordinator.commit_plan(plan)
        self.assertEqual(coordinator.active_by_generation[("high", 1)], first.txn_id)
        self.assertEqual(coordinator.victim_owners["v1"], first.txn_id)
        self.assertEqual(coordinator.victim_owners["v2"], first.txn_id)

    def test_same_generation_second_distinct_plan_conflicts(self) -> None:
        coordinator = self._coordinator()
        snapshot = coordinator.snapshot()
        plan_one = select_victims(
            snapshot, coordinator.pods["high"].view(), "scheduler-a",
            target_node_id="node-a", generation=1, plan_id="plan-one",
        )
        coordinator.commit_plan(plan_one)
        plan_two = select_victims(
            snapshot, coordinator.pods["high"].view(), "scheduler-b",
            target_node_id="node-a", generation=1, plan_id="plan-two",
        )
        # Simulate a scheduler that has caught up its revision but still uses
        # a distinct plan for the same preemptor generation.
        object.__setattr__(plan_two, "base_revision", coordinator.revision)
        with self.assertRaises(PreemptionConflict) as context:
            coordinator.commit_plan(plan_two)
        self.assertEqual(context.exception.code, "PREEMPTOR_GENERATION_ALREADY_HAS_VALID_SET")

    def test_each_victim_can_be_terminated_only_once(self) -> None:
        result = run_primary_scenario()
        coordinator = result["coordinator"]
        for uid in ("low-1", "low-2", "low-3", "low-4"):
            pod = coordinator.pods[uid]
            self.assertEqual(pod.status, PodStatus.TERMINATED)
            self.assertIsNotNone(pod.termination_request_id)
            self.assertIsNotNone(pod.termination_txn_id)
        self.assertEqual(
            coordinator.pods["low-1"].termination_txn_id,
            coordinator.pods["low-2"].termination_txn_id,
        )
        self.assertNotEqual(
            coordinator.pods["low-1"].termination_txn_id,
            coordinator.pods["low-3"].termination_txn_id,
        )


if __name__ == "__main__":
    unittest.main()
