"""Deterministic seeded chaos interleavings for the preemption coordinator."""

from __future__ import annotations

import random
from typing import Any

from .coordinator import PreemptionCoordinator
from .errors import (
    CapacityExceeded,
    StaleSnapshotError,
    PreemptionConflict,
    NoViableVictims,
    NoViableNode,
    TransactionStateError,
)
from .models import MemoryLimits, Node, Pod, PodStatus, Resource, TxStatus
from .planner import select_victims


EXPECTED_ERRORS = (
    StaleSnapshotError,
    PreemptionConflict,
    NoViableVictims,
    NoViableNode,
    TransactionStateError,
    CapacityExceeded,
)


def _progress_transaction(coordinator: PreemptionCoordinator, txn_id: str) -> None:
    txn = coordinator.get_transaction(txn_id)
    if txn.status == TxStatus.CLAIMED:
        coordinator.dispatch_terminations(txn_id)
    txn = coordinator.get_transaction(txn_id)
    if txn.status == TxStatus.TERMINATING:
        for victim_uid in txn.plan.victim_uids:
            pod = coordinator.pods[victim_uid]
            if pod.status == PodStatus.TERMINATING:
                coordinator.complete_termination(victim_uid)
        coordinator.bind_preemptor(txn_id)


def run_chaos_seed(seed: int, *, steps: int = 36) -> dict[str, Any]:
    rng = random.Random(20261211 + seed)
    limits = MemoryLimits(
        max_pods=512,
        max_waiting_pods=256,
        max_preemption_records=1024,
        max_victim_sets=1024,
        max_transactions=512,
        max_scheduler_caches=4,
        max_cache_events=4096,
    )
    coordinator = PreemptionCoordinator(limits=limits)
    nodes = ("chaos-node-0", "chaos-node-1", "chaos-node-2")
    for node_id in nodes:
        coordinator.add_node(Node(node_id, Resource(8000, 12288)))

    victim_uids: list[str] = []
    for index in range(18):
        uid = f"chaos-v-{seed}-{index}"
        victim_uids.append(uid)
        cpu = rng.choice((500, 750, 1000, 1250))
        memory = rng.choice((512, 1024, 1536))
        coordinator.add_pod(Pod(
            uid=uid, name=uid, priority=rng.choice((10, 20, 30)),
            cpu_millis=cpu, memory_mib=memory,
            node_id=nodes[index % len(nodes)], status=PodStatus.RUNNING,
        ))

    high_uids: list[str] = []
    for index in range(8):
        uid = f"chaos-h-{seed}-{index}"
        high_uids.append(uid)
        coordinator.add_pod(Pod(
            uid=uid, name=uid, priority=rng.choice((80, 90, 100)),
            cpu_millis=rng.choice((3000, 4000, 5000)),
            memory_mib=rng.choice((2048, 4096, 6144)),
            status=PodStatus.PENDING, generation=1,
        ))
    for scheduler_id in ("chaos-cache-a", "chaos-cache-b"):
        coordinator.attach_cache(scheduler_id)

    tracked_txns: list[str] = []
    active_txns: set[str] = set()
    counts = {"commits": 0, "stale": 0, "conflicts": 0, "no_victims": 0,
              "rollbacks": 0, "normal": 0, "progress": 0, "clock": 0}
    unexpected: list[str] = []

    for step in range(steps):
        action = rng.randrange(5)
        try:
            if action == 0:
                high_uid = rng.choice(high_uids)
                target = rng.choice(nodes)
                snapshot = coordinator.snapshot()
                plan = select_victims(
                    snapshot, coordinator.pods[high_uid].view(),
                    f"chaos-scheduler-{seed}-{step}", target_node_id=target,
                    generation=coordinator.pods[high_uid].generation,
                )
                txn = coordinator.commit_plan(plan)
                tracked_txns.append(txn.txn_id)
                active_txns.add(txn.txn_id)
                counts["commits"] += 1

            elif action == 1:
                high_uid = rng.choice(high_uids)
                target = rng.choice(nodes)
                snapshot = coordinator.snapshot()
                plan = select_victims(
                    snapshot, coordinator.pods[high_uid].view(),
                    f"chaos-stale-{seed}-{step}", target_node_id=target,
                    generation=coordinator.pods[high_uid].generation,
                )
                normal = Pod(
                    uid=f"chaos-normal-{seed}-{step}", name="normal",
                    priority=50, cpu_millis=500, memory_mib=512,
                )
                coordinator.schedule_pod(normal)
                counts["normal"] += 1
                try:
                    coordinator.commit_plan(plan)
                except StaleSnapshotError:
                    counts["stale"] += 1
                except PreemptionConflict:
                    counts["conflicts"] += 1
                except NoViableVictims:
                    counts["no_victims"] += 1

            elif action == 2 and active_txns:
                txn_id = rng.choice(sorted(active_txns))
                if rng.random() < 0.35:
                    coordinator.abort_transaction(
                        txn_id, f"chaos seed {seed} step {step} abort",
                        partial=rng.random() < 0.4,
                    )
                    active_txns.discard(txn_id)
                    counts["rollbacks"] += 1
                else:
                    _progress_transaction(coordinator, txn_id)
                    counts["progress"] += 1
                    txn = coordinator.get_transaction(txn_id)
                    if txn.status == TxStatus.SUCCEEDED:
                        active_txns.discard(txn_id)

            elif action == 3 and active_txns:
                for txn_id in list(sorted(active_txns)):
                    _progress_transaction(coordinator, txn_id)
                    txn = coordinator.get_transaction(txn_id)
                    if txn.status == TxStatus.SUCCEEDED:
                        active_txns.discard(txn_id)
                    elif txn.status in (TxStatus.FAILED, TxStatus.ROLLED_BACK):
                        active_txns.discard(txn_id)
                counts["progress"] += 1

            else:
                coordinator.advance_clock(rng.randint(1, 80))
                counts["clock"] += 1

            if step % 8 == 7:
                violations = coordinator.validate_invariants()
                if violations:
                    unexpected.extend(f"step-{step}:{item}" for item in violations)
                    break
        except EXPECTED_ERRORS as error:
            if isinstance(error, StaleSnapshotError):
                counts["stale"] += 1
            elif isinstance(error, PreemptionConflict):
                counts["conflicts"] += 1
            elif isinstance(error, NoViableVictims):
                counts["no_victims"] += 1
            else:
                counts["conflicts"] += 1
        except Exception as error:  # pragma: no cover - chaos diagnostic
            unexpected.append(f"step-{step}:{type(error).__name__}:{error}")
            break

    for txn_id in list(tracked_txns):
        try:
            txn = coordinator.get_transaction(txn_id)
            if txn.status in (TxStatus.CLAIMED, TxStatus.TERMINATING):
                if rng.random() < 0.5:
                    coordinator.abort_transaction(txn_id, f"chaos drain seed {seed}")
                else:
                    _progress_transaction(coordinator, txn_id)
        except Exception as error:  # pragma: no cover
            unexpected.append(f"drain-{txn_id}:{type(error).__name__}:{error}")

    violations = coordinator.validate_invariants()
    unexpected.extend(violations)
    memory = coordinator.memory_report()
    return {
        "seed": seed,
        "ok": not unexpected,
        "steps": steps,
        "counts": counts,
        "committed_transactions": len(tracked_txns),
        "unexpected": unexpected[:20],
        "violations": violations[:20],
        "memory_counts": memory["counts"],
        "convergence_clock_ms": coordinator.clock.now_ms(),
    }


def run_chaos_suite(case_count: int = 32, *, steps: int = 36) -> dict[str, Any]:
    results = [run_chaos_seed(seed, steps=steps) for seed in range(case_count)]
    passed = sum(result["ok"] for result in results)
    return {
        "ok": passed == case_count,
        "case_count": case_count,
        "passed_cases": passed,
        "results": results,
    }
