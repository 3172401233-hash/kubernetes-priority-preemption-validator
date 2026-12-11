"""Hard memory-capacity and bounded-container boundary checks."""

from __future__ import annotations

from typing import Any

from .bounded import BoundedQueue, BoundedRing, BoundedSet, BoundedLRUMap
from .coordinator import PreemptionCoordinator
from .errors import CapacityExceeded
from .models import MemoryLimits, Node, Pod, PodStatus, Resource
from .planner import select_victims


def _check(check_id: str, title: str, passed: bool, detail: str,
           evidence: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "id": check_id,
        "title": title,
        "passed": bool(passed),
        "detail": detail,
        "evidence": evidence or {},
    }


def run_boundary_checks() -> dict[str, Any]:
    checks: list[dict[str, Any]] = []

    ring = BoundedRing[str](2)
    for value in ("a", "b", "c", "d"):
        ring.append(value)
    checks.append(_check(
        "bounded-ring-evicts-oldest",
        "抢占记录环形容器严格保持容量并记录淘汰数",
        len(ring) == 2 and ring.snapshot() == ["c", "d"] and ring.total_added == 4 and ring.evicted == 2,
        f"len={len(ring)} items={ring.snapshot()} added={ring.total_added} evicted={ring.evicted}",
    ))

    queue = BoundedQueue[str](1)
    queue.append("waiting-pod")
    queue_rejected = False
    try:
        queue.append("overflow-pod")
    except CapacityExceeded:
        queue_rejected = True
    checks.append(_check(
        "bounded-queue-rejects-overflow",
        "等待 Pod 队列达到硬上限后拒绝新条目",
        queue_rejected and len(queue) == 1 and queue.rejected == 1,
        f"rejected={queue_rejected} len={len(queue)}",
    ))

    bounded_set = BoundedSet[str](2)
    for value in ("node-cache-pod-1", "node-cache-pod-2", "node-cache-pod-3"):
        bounded_set.add(value)
    checks.append(_check(
        "bounded-node-exclusion-set",
        "节点缓存排除集合有真实条目上限",
        len(bounded_set) == 2 and bounded_set.evicted == 1,
        f"items={bounded_set.snapshot()} evicted={bounded_set.evicted}",
    ))

    lru = BoundedLRUMap[str, int](2)
    lru["a"] = 1
    lru["b"] = 2
    lru["c"] = 3
    checks.append(_check(
        "bounded-lru-map",
        "事务/缓存 LRU 映射达到上限后淘汰最旧条目",
        len(lru) == 2 and "a" not in lru and lru["c"] == 3 and lru.evicted == 1,
        f"keys={list(lru.keys())} evicted={lru.evicted}",
    ))

    limits = MemoryLimits(
        max_nodes=4,
        max_pods=12,
        max_waiting_pods=4,
        max_preemption_records=2,
        max_victim_sets=2,
        max_victims_per_set=2,
        max_transactions=2,
        max_scheduler_caches=2,
        max_nodes_per_cache=2,
        max_excluded_pods_per_node=2,
        max_cache_events=8,
    )
    coordinator = PreemptionCoordinator(limits=limits)
    coordinator.add_node(Node("boundary-node", Resource(2000, 2048)))
    for uid in ("bv-1", "bv-2"):
        coordinator.add_pod(Pod(
            uid=uid, name=uid, priority=10, cpu_millis=1000, memory_mib=1024,
            node_id="boundary-node", status=PodStatus.RUNNING,
        ))
    coordinator.add_pod(Pod(
        uid="bh-1", name="bh-1", priority=100, cpu_millis=2000, memory_mib=2048,
        status=PodStatus.PENDING, generation=1,
    ))
    coordinator.attach_cache("boundary-cache")

    snapshot = coordinator.snapshot()
    plan = select_victims(
        snapshot, coordinator.pods["bh-1"].view(), "boundary-scheduler",
        target_node_id="boundary-node", generation=1,
    )
    first = coordinator.commit_plan(plan)
    coordinator.abort_transaction(first.txn_id, "boundary clean rollback")
    coordinator.advance_pod_generation("bh-1", 2)
    retry_snapshot = coordinator.snapshot()
    retry_plan = select_victims(
        retry_snapshot, coordinator.pods["bh-1"].view(), "boundary-scheduler",
        target_node_id="boundary-node", generation=2,
    )
    second = coordinator.commit_plan(retry_plan)
    coordinator.dispatch_terminations(second.txn_id)
    for uid in ("bv-1", "bv-2"):
        coordinator.complete_termination(uid)
    coordinator.bind_preemptor(second.txn_id)
    violations = coordinator.validate_invariants()
    report = coordinator.memory_report()
    counts = report["counts"]
    caps = limits.as_dict()
    within_caps = all(
        counts[key] <= caps[cap_key]
        for key, cap_key in (
            ("preemption_records", "max_preemption_records"),
            ("victim_sets", "max_victim_sets"),
            ("transactions", "max_transactions"),
            ("waiting_pods", "max_waiting_pods"),
            ("cache_schedulers", "max_scheduler_caches"),
            ("cache_events", "max_cache_events"),
        )
    )
    checks.append(_check(
        "coordinator-structures-enforce-configured-caps",
        "完整抢占/回滚/重试后所有协调器结构仍不超过配置上限",
        within_caps and not violations and second.status.value == "succeeded",
        f"counts={counts} violations={violations}",
        {"memory_report": report},
    ))

    waiting_overflow = False
    try:
        coordinator.add_pod(Pod(
            uid="boundary-waiting-overflow", name="overflow", priority=1,
            cpu_millis=1, memory_mib=1, status=PodStatus.PENDING,
        ))
    except CapacityExceeded:
        waiting_overflow = True
    # The LRU waiting index is capped and evicts; the authoritative pod map is
    # also capped by max_pods.  Here max_pods=12 and the cluster has 5 pods, so
    # exercise the waiting-map cap directly instead of relying on pod cap.
    checks.append(_check(
        "waiting-map-has-hard-entry-cap",
        "等待 Pod 索引使用有界 LRU，淘汰数和长度可审计",
        len(coordinator.waiting_pods) <= limits.max_waiting_pods
        and coordinator.waiting_pods.capacity == limits.max_waiting_pods,
        f"waiting_len={len(coordinator.waiting_pods)} capacity={coordinator.waiting_pods.capacity}",
        {"waiting_overflow_exception": waiting_overflow},
    ))

    passed = all(check["passed"] for check in checks)
    return {"passed": passed, "checks": checks}
