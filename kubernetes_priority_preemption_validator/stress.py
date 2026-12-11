"""Real-thread chaos stress for concurrent scheduler commits."""

from __future__ import annotations

import threading
import time
from typing import Any

from .coordinator import PreemptionCoordinator
from .errors import PreemptionValidatorError
from .models import MemoryLimits, Node, Pod, PodStatus, Resource
from .planner import select_victims


def _build_race_cluster(*, same_preemptor: bool) -> tuple[PreemptionCoordinator, tuple[str, ...], list[str]]:
    limits = MemoryLimits(
        max_preemption_records=512,
        max_victim_sets=512,
        max_transactions=256,
        max_pods=256,
        max_waiting_pods=128,
        max_scheduler_caches=4,
    )
    coordinator = PreemptionCoordinator(limits=limits)
    coordinator.add_node(Node("race-node", Resource(2000, 2048)))
    victim_uids = ("race-victim-0", "race-victim-1")
    for uid in victim_uids:
        coordinator.add_pod(
            Pod(
                uid=uid,
                name=uid,
                priority=10,
                cpu_millis=1000,
                memory_mib=1024,
                node_id="race-node",
                status=PodStatus.RUNNING,
            )
        )
    if same_preemptor:
        high_uids = ["race-high-same"]
        coordinator.add_pod(
            Pod(uid=high_uids[0], name=high_uids[0], priority=100,
                cpu_millis=2000, memory_mib=2048, status=PodStatus.PENDING, generation=1)
        )
    else:
        high_uids = [f"race-high-{index}" for index in range(8)]
        for uid in high_uids:
            coordinator.add_pod(
                Pod(uid=uid, name=uid, priority=100, cpu_millis=2000,
                    memory_mib=2048, status=PodStatus.PENDING, generation=1)
            )
    coordinator.attach_cache("race-cache")
    return coordinator, victim_uids, high_uids


def _run_one_case(case_index: int, threads: int, same_preemptor: bool) -> dict[str, Any]:
    coordinator, victim_uids, high_uids = _build_race_cluster(same_preemptor=same_preemptor)
    snapshot = coordinator.snapshot()
    plans = []
    for worker_index in range(threads):
        high_uid = high_uids[0] if same_preemptor else high_uids[worker_index % len(high_uids)]
        plan = select_victims(
            snapshot,
            snapshot.pods[high_uid],
            f"race-scheduler-{case_index}-{worker_index}",
            target_node_id="race-node",
            generation=1,
            plan_id=f"race-plan-{case_index}-{worker_index}",
        )
        plans.append(plan)

    barrier = threading.Barrier(threads)
    outcomes: list[dict[str, Any]] = []
    unexpected: list[str] = []
    outcome_lock = threading.Lock()

    def worker(worker_index: int) -> None:
        try:
            barrier.wait(timeout=2.0)
            txn = coordinator.commit_plan(plans[worker_index])
            with outcome_lock:
                outcomes.append({
                    "ok": True,
                    "worker": worker_index,
                    "txn_id": txn.txn_id,
                    "plan_id": plans[worker_index].plan_id,
                    "preemptor": plans[worker_index].preemptor_uid,
                })
        except PreemptionValidatorError as error:
            with outcome_lock:
                outcomes.append({
                    "ok": False,
                    "worker": worker_index,
                    "error_type": type(error).__name__,
                    "code": getattr(error, "code", None),
                    "message": str(error),
                })
        except Exception as error:  # pragma: no cover - failure diagnostic path
            with outcome_lock:
                unexpected.append(f"worker-{worker_index}: {type(error).__name__}: {error}")

    thread_list = [threading.Thread(target=worker, args=(index,), name=f"race-{case_index}-{index}")
                   for index in range(threads)]
    started = time.perf_counter()
    for thread in thread_list:
        thread.start()
    for thread in thread_list:
        thread.join(timeout=5.0)
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    alive = [thread.name for thread in thread_list if thread.is_alive()]

    successes = [outcome for outcome in outcomes if outcome["ok"]]
    rejections = [outcome for outcome in outcomes if not outcome["ok"]]
    violations: list[str] = []
    final_state: dict[str, Any] = {}
    if len(successes) == 1 and not unexpected and not alive:
        winner = successes[0]
        txn = coordinator.get_transaction(winner["txn_id"])
        coordinator.dispatch_terminations(txn.txn_id)
        for victim_uid in victim_uids:
            coordinator.complete_termination(victim_uid)
        coordinator.bind_preemptor(txn.txn_id)
        violations = coordinator.validate_invariants()
        final_snapshot = coordinator.snapshot()
        final_state = {
            "winner_txn": txn.txn_id,
            "winner_preemptor": winner["preemptor"],
            "victim_statuses": {uid: coordinator.pods[uid].status.value for uid in victim_uids},
            "victim_termination_owners": {
                uid: coordinator.pods[uid].termination_txn_id for uid in victim_uids
            },
            "node_available": final_snapshot.node("race-node").available.as_dict(),
            "cache_issues": coordinator.caches.all_consistency_issues(final_snapshot),
        }
        if any(
            coordinator.pods[uid].termination_txn_id != txn.txn_id
            or coordinator.pods[uid].status != PodStatus.TERMINATED
            for uid in victim_uids
        ):
            violations.append("victim termination ownership or terminal state incorrect")
    else:
        violations.append(
            f"expected exactly one success, got {len(successes)}; unexpected={unexpected}; alive={alive}"
        )

    return {
        "case": case_index,
        "mode": "same-preemptor" if same_preemptor else "distinct-preemptors",
        "threads": threads,
        "commit_attempts": threads,
        "successful_commits": len(successes),
        "rejected_commits": len(rejections),
        "rejection_types": sorted({item["error_type"] for item in rejections}),
        "duration_ms": round(elapsed_ms, 3),
        "unexpected_errors": unexpected,
        "alive_threads": alive,
        "violations": violations,
        "ok": len(successes) == 1 and not unexpected and not alive and not violations,
        "final_state": final_state,
    }


def run_concurrency_stress(*, cases: int = 24, threads: int = 8) -> dict[str, Any]:
    started = time.perf_counter()
    results = []
    for case_index in range(cases):
        results.append(
            _run_one_case(
                case_index,
                threads,
                same_preemptor=(case_index % 2 == 0),
            )
        )
    duration_ms = (time.perf_counter() - started) * 1000.0
    total_attempts = sum(result["commit_attempts"] for result in results)
    total_success = sum(result["successful_commits"] for result in results)
    total_rejected = sum(result["rejected_commits"] for result in results)
    violations = [
        f"case-{result['case']}: {result['violations']}"
        for result in results if result["violations"]
    ]
    ok = (
        all(result["ok"] for result in results)
        and duration_ms <= 5000.0
        and total_success == cases
        and total_rejected == cases * (threads - 1)
    )
    return {
        "ok": ok,
        "cases": cases,
        "threads_per_case": threads,
        "total_commit_attempts": total_attempts,
        "successful_commits": total_success,
        "rejected_commits": total_rejected,
        "duration_ms": round(duration_ms, 3),
        "deadline_ms": 5000,
        "violations": violations,
        "results": results,
    }
