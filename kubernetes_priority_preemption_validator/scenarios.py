"""Deterministic end-to-end scenarios for the preemption validator."""

from __future__ import annotations

from typing import Any

from .clock import LogicalClock
from .coordinator import PreemptionCoordinator, TerminationDispatchError
from .errors import PreemptionValidatorError, StaleSnapshotError
from .models import MemoryLimits, Node, Pod, PodStatus, Resource, TxStatus
from .planner import select_victims


def make_check(check_id: str, title: str, passed: bool, detail: str,
               evidence: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "id": check_id,
        "title": title,
        "passed": bool(passed),
        "detail": detail,
        "evidence": evidence or {},
    }


def build_primary_cluster(
    *,
    limits: MemoryLimits | None = None,
    clock: LogicalClock | None = None,
    attach_caches: bool = True,
) -> PreemptionCoordinator:
    coordinator = PreemptionCoordinator(limits=limits or MemoryLimits(), clock=clock or LogicalClock(0))
    coordinator.add_node(Node("node-a", Resource(8000, 16384)))
    coordinator.add_node(Node("node-b", Resource(8000, 16384)))

    for uid, priority in (("low-1", 10), ("low-2", 10), ("low-3", 20), ("low-4", 20)):
        coordinator.add_pod(
            Pod(
                uid=uid,
                name=uid,
                priority=priority,
                cpu_millis=2000,
                memory_mib=4096,
                node_id="node-a",
                status=PodStatus.RUNNING,
                created_at_ms=0,
            )
        )

    coordinator.add_pod(
        Pod(
            uid="normal-b",
            name="normal-b",
            priority=50,
            cpu_millis=3000,
            memory_mib=4096,
            node_id="node-b",
            status=PodStatus.RUNNING,
            created_at_ms=0,
            labels={"workload": "unaffected"},
        )
    )
    coordinator.add_pod(
        Pod(
            uid="high-a",
            name="high-a",
            priority=100,
            cpu_millis=4000,
            memory_mib=8192,
            status=PodStatus.PENDING,
            generation=1,
            created_at_ms=0,
        )
    )
    coordinator.add_pod(
        Pod(
            uid="high-b",
            name="high-b",
            priority=90,
            cpu_millis=4000,
            memory_mib=8192,
            status=PodStatus.PENDING,
            generation=1,
            created_at_ms=0,
        )
    )

    if attach_caches:
        for scheduler_id in ("scheduler-a", "scheduler-b", "scheduler-c"):
            coordinator.attach_cache(scheduler_id)
    return coordinator


def run_primary_scenario() -> dict[str, Any]:
    coordinator = build_primary_cluster()
    checks: list[dict[str, Any]] = []

    def add(check_id: str, title: str, passed: bool, detail: str,
            evidence: dict[str, Any] | None = None) -> None:
        checks.append(make_check(check_id, title, passed, detail, evidence))

    snapshot = coordinator.snapshot()
    plan_a = select_victims(
        snapshot, coordinator.pods["high-a"].view(), "scheduler-a",
        target_node_id="node-a", generation=1,
    )
    plan_b = select_victims(
        snapshot, coordinator.pods["high-b"].view(), "scheduler-b",
        target_node_id="node-a", generation=1,
    )
    add(
        "same-snapshot-same-victims",
        "两个调度器基于同一容量周期选择同一牺牲者组",
        plan_a.victim_uids == plan_b.victim_uids == ("low-1", "low-2"),
        f"A={plan_a.victim_uids} B={plan_b.victim_uids} revision={snapshot.revision}",
        {"plan_a": plan_a.plan_id, "plan_b": plan_b.plan_id,
         "capacity_generation": snapshot.capacity_generation,
         "record_generation": snapshot.preemption_generation},
    )

    txn_a = coordinator.commit_plan(plan_a)
    stale_error: StaleSnapshotError | None = None
    try:
        coordinator.commit_plan(plan_b)
    except StaleSnapshotError as error:
        stale_error = error
    add(
        "stale-second-commit-rejected",
        "第二个调度器的过期提交被代次/版本栅栏拒绝",
        stale_error is not None
        and stale_error.base_revision == snapshot.revision
        and stale_error.current_revision > snapshot.revision,
        f"error={stale_error.to_dict() if stale_error else None}",
        {"conflicts": stale_error.conflicts if stale_error else []},
    )
    add(
        "one-valid-set-per-high-generation",
        "high-a 第一代只有一组有效牺牲者和预留事务",
        coordinator.active_by_generation.get(("high-a", 1)) == txn_a.txn_id
        and ("high-b", 1) not in coordinator.active_by_generation,
        f"active={dict(coordinator.active_by_generation)}",
        {"txn_a": txn_a.txn_id},
    )
    add(
        "victim-ownership-atomic",
        "low-1/low-2 被唯一事务原子认领",
        coordinator.victim_owners.get("low-1") == txn_a.txn_id
        and coordinator.victim_owners.get("low-2") == txn_a.txn_id,
        f"owners={ {uid: coordinator.victim_owners.get(uid) for uid in ('low-1', 'low-2')} }",
    )

    coordinator.advance_clock(25)
    requests_a = coordinator.dispatch_terminations(txn_a.txn_id)
    snapshot_terminating = coordinator.snapshot()
    node_a_after_termination = snapshot_terminating.node("node-a")
    add(
        "termination-request-once-and-excluded",
        "第一批牺牲者只收到一次终止请求并立即退出可调度容量",
        len(requests_a) == 2
        and all(coordinator.pods[uid].status == PodStatus.TERMINATING for uid in ("low-1", "low-2"))
        and node_a_after_termination.terminating_used == Resource(4000, 8192)
        and node_a_after_termination.available == Resource.zero()
        and set(node_a_after_termination.excluded_uids) == {"low-1", "low-2"},
        f"requests={[r.request_id for r in requests_a]} available={node_a_after_termination.available.as_dict()}",
        {"node": node_a_after_termination.as_dict()},
    )
    cache_issues_after_claim = coordinator.caches.all_consistency_issues(snapshot_terminating)
    add(
        "all-scheduler-caches-synchronized",
        "三个调度器缓存都看到同一终止/排除视图",
        not cache_issues_after_claim,
        f"issues={cache_issues_after_claim}",
        {"cache_ids": coordinator.caches.cache_ids()},
    )

    refreshed = coordinator.snapshot()
    plan_b_alt = select_victims(
        refreshed, coordinator.pods["high-b"].view(), "scheduler-b",
        target_node_id="node-a", generation=1,
    )
    txn_b = coordinator.commit_plan(plan_b_alt)
    add(
        "loser-refreshes-and-uses-disjoint-set",
        "失败的 high-b 刷新快照后选择另一组低优先级 Pod",
        plan_b_alt.victim_uids == ("low-3", "low-4")
        and txn_b.plan.victim_uids == ("low-3", "low-4"),
        f"alternative={plan_b_alt.victim_uids} revision={refreshed.revision}",
    )

    coordinator.advance_clock(20)
    coordinator.dispatch_terminations(txn_b.txn_id)
    coordinator.advance_clock(120)
    for victim_uid in ("low-1", "low-2"):
        coordinator.complete_termination(victim_uid)
    coordinator.bind_preemptor(txn_a.txn_id)
    coordinator.advance_clock(120)
    for victim_uid in ("low-3", "low-4"):
        coordinator.complete_termination(victim_uid)
    coordinator.bind_preemptor(txn_b.txn_id)
    coordinator.advance_clock(220)

    normal_new = Pod(
        uid="normal-new",
        name="normal-new",
        priority=50,
        cpu_millis=2000,
        memory_mib=2048,
        created_at_ms=0,
        labels={"workload": "unaffected"},
    )
    scheduled_node = coordinator.schedule_pod(normal_new)

    final_snapshot = coordinator.snapshot()
    final_node_a = final_snapshot.node("node-a")
    final_cache_issues = coordinator.caches.all_consistency_issues(final_snapshot)
    violations = coordinator.validate_invariants()
    convergence_ms = coordinator.clock.now_ms()

    add(
        "victims-terminated-exactly-once",
        "四个低优先级 Pod 各只属于一个终止流程并最终终止",
        all(
            coordinator.pods[uid].status == PodStatus.TERMINATED
            and coordinator.pods[uid].termination_request_id is not None
            for uid in ("low-1", "low-2", "low-3", "low-4")
        )
        and coordinator.pods["low-1"].termination_txn_id == txn_a.txn_id
        and coordinator.pods["low-2"].termination_txn_id == txn_a.txn_id
        and coordinator.pods["low-3"].termination_txn_id == txn_b.txn_id
        and coordinator.pods["low-4"].termination_txn_id == txn_b.txn_id,
        "termination ownership is disjoint and idempotent",
    )
    add(
        "preemptors-bound-to-reserved-capacity",
        "high-a/high-b 分别绑定到各自事务释放的容量",
        coordinator.pods["high-a"].status == PodStatus.RUNNING
        and coordinator.pods["high-a"].node_id == "node-a"
        and coordinator.pods["high-b"].status == PodStatus.RUNNING
        and coordinator.pods["high-b"].node_id == "node-a"
        and final_node_a.running_uids == ("high-a", "high-b")
        and final_node_a.available == Resource.zero(),
        f"node-a={final_node_a.as_dict()}",
    )
    add(
        "cache-converges-after-success",
        "抢占完成后所有节点缓存撤销牺牲者排除并与账本一致",
        not final_cache_issues
        and all(cache.excluded_uids("node-a") == [] for cache in coordinator.caches.caches.values()),
        f"issues={final_cache_issues}",
        {"cache_excluded": {
            scheduler_id: cache.excluded_uids("node-a")
            for scheduler_id, cache in coordinator.caches.caches.items()
        }},
    )
    add(
        "unaffected-workloads-continue",
        "node-b 上的普通负载保持运行并接纳新普通 Pod",
        coordinator.pods["normal-b"].status == PodStatus.RUNNING
        and coordinator.pods["normal-b"].node_id == "node-b"
        and scheduled_node == "node-b"
        and coordinator.pods["normal-new"].status == PodStatus.RUNNING
        and coordinator.pods["normal-new"].node_id == "node-b",
        f"normal-new scheduled on {scheduled_node}",
    )
    add(
        "convergence-within-five-seconds",
        "竞态到全部状态/缓存收敛的逻辑时间不超过 5000ms",
        convergence_ms <= MemoryLimits().convergence_deadline_ms,
        f"convergence_ms={convergence_ms} limit=5000",
        {"convergence_ms": convergence_ms},
    )
    add(
        "authoritative-invariants-clean",
        "代次索引、牺牲者归属、资源账本和缓存全部满足不变量",
        not violations,
        f"violations={violations}",
        {"metrics": dict(coordinator.metrics)},
    )
    memory_report = coordinator.memory_report()
    counts = memory_report["counts"]
    limits = memory_report["limits"]
    bounds_ok = (
        counts["preemption_records"] <= limits["max_preemption_records"]
        and counts["victim_sets"] <= limits["max_victim_sets"]
        and counts["transactions"] <= limits["max_transactions"]
        and counts["waiting_pods"] <= limits["max_waiting_pods"]
        and counts["cache_schedulers"] <= limits["max_scheduler_caches"]
    )
    add(
        "memory-structures-have-real-bounds",
        "抢占记录、牺牲者集合、事务、等待 Pod 和缓存均在硬上限内",
        bounds_ok,
        f"counts={counts}",
        {"memory": memory_report},
    )

    return {
        "ok": all(check["passed"] for check in checks),
        "checks": checks,
        "summary": {
            "scenario": "primary-two-high-pods-same-victim-group",
            "convergence_ms": convergence_ms,
            "txn_a": txn_a.txn_id,
            "txn_b": txn_b.txn_id,
            "stale_commit_conflicts": stale_error.conflicts if stale_error else [],
            "revision": coordinator.revision,
            "memory_counts": counts,
            "metrics": dict(coordinator.metrics),
        },
        "coordinator": coordinator,
    }


def build_rollback_cluster() -> PreemptionCoordinator:
    coordinator = PreemptionCoordinator(clock=LogicalClock(0))
    coordinator.add_node(Node("node-fail", Resource(10000, 16384)))
    coordinator.add_node(Node("node-other", Resource(4000, 8192)))
    for uid in ("fail-v1", "fail-v2"):
        coordinator.add_pod(
            Pod(uid=uid, name=uid, priority=10, cpu_millis=3000, memory_mib=4096,
                node_id="node-fail", status=PodStatus.RUNNING)
        )
    coordinator.add_pod(
        Pod(uid="other-normal", name="other-normal", priority=50, cpu_millis=1000,
            memory_mib=1024, node_id="node-other", status=PodStatus.RUNNING)
    )
    coordinator.add_pod(
        Pod(uid="high-fail", name="high-fail", priority=100, cpu_millis=7000,
            memory_mib=14000, status=PodStatus.PENDING, generation=1)
    )
    for scheduler_id in ("cache-fail-a", "cache-fail-b"):
        coordinator.attach_cache(scheduler_id)
    return coordinator


def run_partial_rollback_scenario() -> dict[str, Any]:
    coordinator = build_rollback_cluster()
    checks: list[dict[str, Any]] = []

    def add(*args: Any) -> None:
        checks.append(make_check(*args))

    snapshot = coordinator.snapshot()
    plan = select_victims(
        snapshot, coordinator.pods["high-fail"].view(), "cache-fail-a",
        target_node_id="node-fail", generation=1,
    )
    txn = coordinator.commit_plan(plan)
    coordinator.advance_clock(50)

    dispatch_error: TerminationDispatchError | None = None

    def fault(victim_uid: str, _index: int) -> None:
        if victim_uid == "fail-v2":
            raise TerminationDispatchError(
                victim_uid, "simulated termination API timeout before request delivery"
            )

    try:
        coordinator.dispatch_terminations(txn.txn_id, fault=fault)
    except TerminationDispatchError as error:
        dispatch_error = error

    partial_snapshot = coordinator.snapshot()
    partial_view = partial_snapshot.node("node-fail")
    add(
        "partial-dispatch-reaches-first-victim",
        "第二个终止请求失败时，第一个请求已被权威记录为终止中",
        dispatch_error is not None
        and coordinator.pods["fail-v1"].status == PodStatus.TERMINATING
        and coordinator.pods["fail-v2"].status == PodStatus.RUNNING
        and partial_view.terminating_used == Resource(3000, 4096)
        and partial_view.reserved_capacity == Resource(4000, 8192)
        and partial_view.available == Resource.zero(),
        f"error={dispatch_error.code if dispatch_error else None}; node={partial_view.as_dict()}",
    )

    report = coordinator.abort_transaction(
        txn.txn_id, "termination dispatch failed; rollback transaction and cache selection",
        partial=True,
    )
    rollback_snapshot = coordinator.snapshot()
    rollback_view = rollback_snapshot.node("node-fail")
    cache_b_excluded = coordinator.caches.caches["cache-fail-b"].excluded_uids("node-fail")
    violations = coordinator.validate_invariants()
    add(
        "rollback-restores-unaccepted-victim",
        "未收到终止请求的 fail-v2 恢复为运行中并清除认领",
        report.restored_uids == ("fail-v2",)
        and coordinator.pods["fail-v2"].status == PodStatus.RUNNING
        and "fail-v2" not in coordinator.victim_owners
        and "fail-v2" not in cache_b_excluded,
        report.as_dict(),
        {"cache_b_excluded": cache_b_excluded},
    )
    add(
        "accepted-terminating-victim-stays-unavailable",
        "已接受终止的 fail-v1 不复活、不重复终止，并继续计入不可调度资源",
        report.retained_terminating_uids == ("fail-v1",)
        and coordinator.pods["fail-v1"].status == PodStatus.TERMINATING
        and rollback_view.terminating_used == Resource(3000, 4096)
        and rollback_view.available == Resource(4000, 8192)
        and set(cache_b_excluded) == {"fail-v1"},
        f"node={rollback_view.as_dict()}",
    )
    add(
        "rollback-resource-view-consistent",
        "回滚后不存在半释放预留，所有缓存与权威账本一致",
        not violations
        and coordinator.active_by_generation.get(("high-fail", 1)) is None
        and all(txn.escrowed_release.is_zero() for txn in coordinator.transactions.values()),
        f"violations={violations}; cache_issues={coordinator.caches.all_consistency_issues(rollback_snapshot)}",
    )

    coordinator.advance_clock(100)
    coordinator.complete_termination("fail-v1")
    recovered_snapshot = coordinator.snapshot()
    recovered_view = recovered_snapshot.node("node-fail")
    add(
        "released-terminating-victim-returns-capacity",
        "已终止的 fail-v1 因事务失败不再被定向预留，资源回到通用账本",
        recovered_view.available == Resource(7000, 12288)
        and recovered_view.excluded_uids == (),
        f"recovered={recovered_view.available.as_dict()}",
    )

    coordinator.advance_pod_generation("high-fail", 2)
    retry_snapshot = coordinator.snapshot()
    retry_plan = select_victims(
        retry_snapshot,
        coordinator.pods["high-fail"].view(),
        "cache-fail-a",
        target_node_id="node-fail",
        generation=2,
    )
    retry_txn = coordinator.commit_plan(retry_plan)
    add(
        "new-generation-selects-only-unterminated-victim",
        "新一代 high-fail 只选择仍在运行且未被失败流程终止的 fail-v2",
        retry_plan.victim_uids == ("fail-v2",)
        and retry_txn.txn_id != txn.txn_id,
        f"retry_victims={retry_plan.victim_uids}",
    )

    coordinator.advance_clock(50)
    coordinator.dispatch_terminations(retry_txn.txn_id)
    coordinator.advance_clock(120)
    coordinator.complete_termination("fail-v2")
    coordinator.bind_preemptor(retry_txn.txn_id)
    coordinator.advance_clock(180)

    normal_recovery = Pod(
        uid="normal-recovery",
        name="normal-recovery",
        priority=50,
        cpu_millis=2000,
        memory_mib=2048,
    )
    other_node = coordinator.schedule_pod(normal_recovery, preferred_node_id="node-other")
    high_pod = coordinator.pods["high-fail"]
    final_snapshot = coordinator.snapshot()
    final_cache_issues = coordinator.caches.all_consistency_issues(final_snapshot)
    final_violations = coordinator.validate_invariants()
    convergence_ms = coordinator.clock.now_ms()
    add(
        "failed-flow-recovery-converges",
        "失败 Saga 回滚后，新一代事务终止剩余受害者并成功绑定 high-fail",
        retry_txn.status == TxStatus.SUCCEEDED
        and high_pod.status == PodStatus.RUNNING
        and high_pod.generation == 2
        and coordinator.pods["fail-v1"].termination_txn_id == txn.txn_id
        and coordinator.pods["fail-v2"].termination_txn_id == retry_txn.txn_id
        and not final_violations
        and not final_cache_issues,
        f"high={high_pod.status.value}/{high_pod.node_id} violations={final_violations} "
        f"cache_issues={final_cache_issues}",
        {"first_report": report.as_dict(), "retry_txn": retry_txn.txn_id},
    )
    add(
        "unaffected-node-workload-scheduled-during-recovery",
        "另一个节点上的普通负载不受失败回滚影响",
        coordinator.pods["other-normal"].status == PodStatus.RUNNING
        and other_node == "node-other"
        and coordinator.pods["normal-recovery"].status == PodStatus.RUNNING,
        f"normal_recovery_node={other_node}",
    )
    add(
        "rollback-convergence-deadline",
        "部分失败、补偿、新代次重调度和缓存对账在 5 秒内收敛",
        convergence_ms <= 5000,
        f"convergence_ms={convergence_ms} limit=5000",
        {"report": report.as_dict()},
    )
    return {
        "ok": all(check["passed"] for check in checks),
        "checks": checks,
        "summary": {"scenario": "partial-dispatch-rollback", "convergence_ms": convergence_ms},
        "coordinator": coordinator,
    }


def run_clean_rollback_retry_scenario() -> dict[str, Any]:
    coordinator = PreemptionCoordinator(clock=LogicalClock(0))
    coordinator.add_node(Node("node-clean", Resource(2000, 2048)))
    for uid in ("clean-v1", "clean-v2"):
        coordinator.add_pod(Pod(uid=uid, name=uid, priority=10, cpu_millis=1000,
                               memory_mib=1024, node_id="node-clean", status=PodStatus.RUNNING))
    coordinator.add_pod(Pod(uid="high-clean", name="high-clean", priority=100,
                           cpu_millis=2000, memory_mib=2048, status=PodStatus.PENDING,
                           generation=1))
    coordinator.attach_cache("clean-cache")
    checks: list[dict[str, Any]] = []
    snapshot = coordinator.snapshot()
    plan = select_victims(snapshot, coordinator.pods["high-clean"].view(), "clean-scheduler",
                          target_node_id="node-clean", generation=1)
    txn = coordinator.commit_plan(plan)
    report = coordinator.abort_transaction(txn.txn_id, "planner cancelled before termination")
    after_rollback = coordinator.snapshot()
    cache_excluded = coordinator.caches.caches["clean-cache"].excluded_uids("node-clean")
    violations = coordinator.validate_invariants()
    checks.append(make_check(
        "clean-rollback-full-restore",
        "终止前失败时牺牲者选择、认领和缓存排除全部撤销",
        report.status == "rolled_back"
        and report.restored_uids == ("clean-v1", "clean-v2")
        and after_rollback.node("node-clean").available == Resource.zero()
        and cache_excluded == []
        and not violations,
        f"report={report.as_dict()} cache={cache_excluded} violations={violations}",
    ))

    coordinator.advance_pod_generation("high-clean", 2)
    retry_snapshot = coordinator.snapshot()
    retry_plan = select_victims(
        retry_snapshot, coordinator.pods["high-clean"].view(), "clean-scheduler",
        target_node_id="node-clean", generation=2,
    )
    retry_txn = coordinator.commit_plan(retry_plan)
    coordinator.dispatch_terminations(retry_txn.txn_id)
    for uid in ("clean-v1", "clean-v2"):
        coordinator.complete_termination(uid)
    coordinator.bind_preemptor(retry_txn.txn_id)
    final_violations = coordinator.validate_invariants()
    checks.append(make_check(
        "new-generation-retry-succeeds",
        "回滚后使用新调度代次建立唯一有效集合并成功",
        retry_txn.status.value == "succeeded"
        and coordinator.pods["high-clean"].status == PodStatus.RUNNING
        and not final_violations,
        f"retry={retry_txn.txn_id} violations={final_violations}",
    ))
    return {
        "ok": all(check["passed"] for check in checks),
        "checks": checks,
        "summary": {"scenario": "clean-rollback-retry"},
        "coordinator": coordinator,
    }


def run_all_deterministic_scenarios() -> dict[str, Any]:
    primary = run_primary_scenario()
    partial = run_partial_rollback_scenario()
    clean = run_clean_rollback_retry_scenario()
    checks = primary["checks"] + partial["checks"] + clean["checks"]
    return {
        "ok": primary["ok"] and partial["ok"] and clean["ok"],
        "checks": checks,
        "primary": primary["summary"],
        "partial_rollback": partial["summary"],
        "clean_rollback": clean["summary"],
    }
