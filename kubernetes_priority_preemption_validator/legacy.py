"""Deliberately unsafe legacy preemption model used as a negative control.

This module is not the implementation to use.  It reproduces the task's
failure chain with the same state shapes so the acceptance suite can prove
that the safe coordinator detects and prevents each violation.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .models import Resource


@dataclass(slots=True)
class LegacyPod:
    uid: str
    priority: int
    demand: Resource
    node_id: str
    status: str = "running"
    termination_requests: int = 0
    termination_owners: list[str] = field(default_factory=list)


@dataclass(slots=True)
class LegacyRecord:
    record_id: str
    scheduler_id: str
    preemptor_uid: str
    generation: int
    victim_uids: tuple[str, ...]
    released: Resource
    cycle: int
    status: str = "committed"


class BuggyPreemptionEngine:
    """A small engine with stale-capacity, no-fence and incomplete-rollback bugs."""

    def __init__(self) -> None:
        self.capacity: dict[str, Resource] = {
            "node-a": Resource(8000, 16384),
            "node-fail": Resource(10000, 16384),
        }
        self.pods: dict[str, LegacyPod] = {}
        self.records: list[LegacyRecord] = []
        self.reservations: dict[str, Resource] = {}
        self.cycle = 0
        self.local_cache_exclusions: dict[str, dict[str, set[str]]] = {
            "scheduler-a": {"node-a": set(), "node-fail": set()},
            "scheduler-b": {"node-a": set(), "node-fail": set()},
        }
        self.sequence = 0

    def add_pod(
        self,
        uid: str,
        priority: int,
        cpu_millis: int,
        memory_mib: int,
        node_id: str,
    ) -> LegacyPod:
        pod = LegacyPod(uid, priority, Resource(cpu_millis, memory_mib), node_id)
        self.pods[uid] = pod
        return pod

    def next_cycle(self) -> int:
        self.cycle += 1
        return self.cycle

    def buggy_available(self, node_id: str) -> Resource:
        # BUG: terminating pods are omitted from used capacity, as if their
        # resources had already been released before deletion completed.
        used = Resource.zero()
        for pod in self.pods.values():
            if pod.node_id == node_id and pod.status == "running":
                used = used.add(pod.demand)
        return self.capacity[node_id].sub(used)

    def same_snapshot_plan(self, scheduler_id: str, preemptor_uid: str, victims: tuple[str, ...],
                           generation: int = 1) -> dict[str, Any]:
        released = Resource.zero()
        for uid in victims:
            released = released.add(self.pods[uid].demand)
        return {
            "plan_id": f"legacy-plan-{scheduler_id}-{preemptor_uid}",
            "scheduler_id": scheduler_id,
            "preemptor_uid": preemptor_uid,
            "generation": generation,
            "node_id": self.pods[victims[0]].node_id,
            "victim_uids": victims,
            "released": released,
            "capacity_cycle": self.cycle,
            "record_cycle": self.cycle - 1,
        }

    def commit(self, plan: dict[str, Any]) -> LegacyRecord:
        # BUG: no global lock, revision check, generation index or victim owner
        # claim.  Every scheduler can commit the same immutable plan.
        self.sequence += 1
        record = LegacyRecord(
            record_id=f"legacy-rec-{self.sequence}",
            scheduler_id=plan["scheduler_id"],
            preemptor_uid=plan["preemptor_uid"],
            generation=plan["generation"],
            victim_uids=tuple(plan["victim_uids"]),
            released=plan["released"],
            cycle=self.cycle,
        )
        self.records.append(record)
        self.reservations[plan["preemptor_uid"]] = plan["released"]
        for uid in plan["victim_uids"]:
            pod = self.pods[uid]
            pod.status = "terminating"
            pod.termination_requests += 1
            pod.termination_owners.append(record.record_id)
            self.local_cache_exclusions[plan["scheduler_id"]][plan["node_id"]].add(uid)
            # The unsafe selection is propagated into every scheduler cache,
            # but rollback later fails to publish inverse invalidations.
            for scheduler_caches in self.local_cache_exclusions.values():
                scheduler_caches[plan["node_id"]].add(uid)
        return record

    def incomplete_rollback(self, record_id: str, cache_scheduler_id: str) -> None:
        # BUG: the record is marked failed, but victim selection and the other
        # scheduler's node-cache exclusions are never invalidated.
        for record in self.records:
            if record.record_id == record_id:
                record.status = "failed"
                break
        # Deliberately do not clear self.local_cache_exclusions[cache_scheduler_id].


def run_legacy_incident() -> dict[str, Any]:
    engine = BuggyPreemptionEngine()
    engine.add_pod("low-1", 10, 2000, 4096, "node-a")
    engine.add_pod("low-2", 10, 2000, 4096, "node-a")
    engine.add_pod("low-3", 20, 2000, 4096, "node-a")
    engine.add_pod("low-4", 20, 2000, 4096, "node-a")
    engine.add_pod("fail-v1", 10, 3000, 4096, "node-fail")
    engine.add_pod("fail-v2", 10, 3000, 4096, "node-fail")
    engine.next_cycle()

    plan_a = engine.same_snapshot_plan("scheduler-a", "high-a", ("low-1", "low-2"))
    plan_b = engine.same_snapshot_plan("scheduler-b", "high-b", ("low-1", "low-2"))
    record_a = engine.commit(plan_a)
    phantom_after_first = engine.buggy_available("node-a")
    record_b = engine.commit(plan_b)
    phantom_after_second = engine.buggy_available("node-a")

    failure_plan = engine.same_snapshot_plan("scheduler-a", "high-fail", ("fail-v1", "fail-v2"), 2)
    failure_record = engine.commit(failure_plan)
    engine.incomplete_rollback(failure_record.record_id, "scheduler-b")
    stale_cache = set(engine.local_cache_exclusions["scheduler-b"]["node-fail"])

    duplicate_terminations = {
        uid: pod.termination_requests
        for uid, pod in engine.pods.items()
        if pod.termination_requests > 1
    }
    duplicate_victim_assignments = [
        {
            "victim_uids": record.victim_uids,
            "preemptor_uid": record.preemptor_uid,
            "record_id": record.record_id,
        }
        for record in engine.records[:2]
    ]
    reserved_by_preemptor = {
        preemptor: resource.as_dict() for preemptor, resource in engine.reservations.items()
    }

    violations = [
        {
            "code": "DUPLICATE_TERMINATION_REQUEST",
            "detail": f"victims received multiple termination requests: {duplicate_terminations}",
        },
        {
            "code": "DUPLICATE_RELEASED_CAPACITY",
            "detail": "two high-priority pods reserved the same victim group",
            "assignments": duplicate_victim_assignments,
        },
        {
            "code": "TERMINATING_POD_COUNTED_AVAILABLE",
            "detail": "buggy available capacity ignores terminating pods",
            "available_after_first_commit": phantom_after_first.as_dict(),
            "available_after_second_commit": phantom_after_second.as_dict(),
        },
        {
            "code": "STALE_CACHE_EXCLUSION_AFTER_ROLLBACK",
            "detail": "another scheduler node cache still excludes rolled-back victims",
            "stale_uids": sorted(stale_cache),
        },
        {
            "code": "CROSS_CYCLE_PLAN_INPUT",
            "detail": "capacity and preemption record generations come from different cycles",
            "capacity_cycle": plan_a["capacity_cycle"],
            "record_cycle": plan_a["record_cycle"],
        },
    ]
    return {
        "engine": "legacy-unsafe",
        "reproduced": True,
        "violation_count": len(violations),
        "violations": violations,
        "duplicate_terminations": duplicate_terminations,
        "reserved_by_preemptor": reserved_by_preemptor,
        "stale_cache_after_rollback": sorted(stale_cache),
        "records": [
            {
                "record_id": record.record_id,
                "scheduler_id": record.scheduler_id,
                "preemptor_uid": record.preemptor_uid,
                "generation": record.generation,
                "victim_uids": list(record.victim_uids),
                "status": record.status,
                "cycle": record.cycle,
            }
            for record in engine.records
        ],
        "evidence": {
            "phantom_available_node_a": phantom_after_second.as_dict(),
            "actual_running_only_used": Resource(4000, 8192).as_dict(),
        },
    }
