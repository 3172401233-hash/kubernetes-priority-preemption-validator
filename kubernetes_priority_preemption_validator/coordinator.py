"""Thread-safe, generation-fenced preemption coordinator.

The coordinator is the single authoritative resource ledger.  Scheduler
planners may run from stale snapshots, but every commit is serialized and
validated against the current revision and victim ownership.  A transaction
owns either one complete victim set for ``(preemptor_uid, generation)`` or
nothing; rollback reconciles claims, escrow and every attached node cache.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Callable
import threading

from .bounded import BoundedLRUMap, BoundedRing
from .bounded import estimate_object_bytes
from .cache import CacheRegistry
from .clock import LogicalClock
from .errors import (
    CapacityExceeded,
    InvariantViolation,
    NoViableNode,
    NoViableVictims,
    PreemptionConflict,
    StaleSnapshotError,
    TransactionStateError,
)
from .models import (
    CacheEvent,
    ClusterSnapshot,
    MemoryLimits,
    Node,
    NodeView,
    Pod,
    PodStatus,
    PreemptionPlan,
    PreemptionRecord,
    PreemptionTransaction,
    Resource,
    RollbackReport,
    TerminationRequest,
    TxStatus,
    VictimSet,
)


class TerminationDispatchError(PreemptionConflict):
    """A termination request delivery failed after zero or more deliveries."""

    def __init__(self, victim_uid: str, message: str, **evidence: Any) -> None:
        super().__init__("TERMINATION_DISPATCH_FAILED", message, victim_uid=victim_uid, **evidence)


class PreemptionCoordinator:
    def __init__(
        self,
        limits: MemoryLimits | None = None,
        clock: LogicalClock | None = None,
        cache_registry: CacheRegistry | None = None,
    ) -> None:
        self.limits = limits or MemoryLimits()
        self.clock = clock or LogicalClock()
        self._lock = threading.RLock()
        self._sequence = 0

        self.revision = 0
        self.capacity_generation = 0
        self.preemption_generation = 0

        self.nodes: dict[str, Node] = {}
        self.pods: dict[str, Pod] = {}
        self.waiting_pods = BoundedLRUMap[str, Pod](self.limits.max_waiting_pods)
        self.node_running_used: dict[str, Resource] = {}
        self.node_terminating_used: dict[str, Resource] = {}
        self.node_escrowed_release: dict[str, Resource] = {}
        self.node_reserved_free: dict[str, Resource] = {}

        self.records = BoundedRing[PreemptionRecord](self.limits.max_preemption_records)
        self.victim_sets = BoundedRing[VictimSet](self.limits.max_victim_sets)
        self.transactions = BoundedLRUMap[str, PreemptionTransaction](self.limits.max_transactions)

        self.active_by_generation: dict[tuple[str, int], str] = {}
        self.victim_owners: dict[str, str] = {}

        self.caches = cache_registry or CacheRegistry(self.limits)
        self.metrics: dict[str, int] = defaultdict(int)

    # ------------------------------------------------------------------ setup

    def _next_id(self, prefix: str) -> str:
        self._sequence += 1
        return f"{prefix}-{self._sequence:06d}"

    def add_node(self, node: Node) -> Node:
        with self._lock:
            if node.node_id in self.nodes:
                raise PreemptionConflict("NODE_EXISTS", f"node {node.node_id} already exists")
            if len(self.nodes) >= self.limits.max_nodes:
                raise CapacityExceeded(
                    f"node cap reached: max_nodes={self.limits.max_nodes}"
                )
            self.nodes[node.node_id] = node
            self.node_running_used[node.node_id] = Resource.zero()
            self.node_terminating_used[node.node_id] = Resource.zero()
            self.node_escrowed_release[node.node_id] = Resource.zero()
            self.node_reserved_free[node.node_id] = Resource.zero()
            self._bump_locked(capacity=True)
            return node

    def add_pod(self, pod: Pod, *, bump_revision: bool = True) -> Pod:
        with self._lock:
            if pod.uid in self.pods:
                raise PreemptionConflict("POD_EXISTS", f"pod {pod.uid} already exists")
            if len(self.pods) >= self.limits.max_pods:
                raise CapacityExceeded(f"pod cap reached: max_pods={self.limits.max_pods}")
            if pod.node_id is not None and pod.node_id not in self.nodes:
                raise PreemptionConflict(
                    "UNKNOWN_NODE", f"pod {pod.uid} references unknown node {pod.node_id}"
                )
            self.pods[pod.uid] = pod
            if pod.status == PodStatus.PENDING:
                self.waiting_pods[pod.uid] = pod
            if pod.node_id is not None and pod.node_id in self.nodes:
                if pod.status == PodStatus.RUNNING:
                    current = self.node_running_used[pod.node_id]
                    self.node_running_used[pod.node_id] = current.add(pod.demand)
                elif pod.status == PodStatus.TERMINATING:
                    current = self.node_terminating_used[pod.node_id]
                    self.node_terminating_used[pod.node_id] = current.add(pod.demand)
            if bump_revision:
                self._bump_locked(capacity=True)
            return pod

    def attach_cache(self, scheduler_id: str):
        with self._lock:
            cache = self.caches.attach(scheduler_id)
            cache.apply_snapshot(self._snapshot_locked())
            return cache

    def advance_clock(self, delta_ms: int) -> int:
        return self.clock.advance(delta_ms)

    def advance_pod_generation(self, pod_uid: str, generation: int) -> int:
        with self._lock:
            pod = self.pods[pod_uid]
            if generation <= pod.generation:
                raise TransactionStateError(
                    f"generation must advance: current={pod.generation} requested={generation}"
                )
            pod.generation = generation
            self._bump_locked(preemption=True)
            self._publish_locked("pod_generation_advanced", None, None, (pod_uid,))
            return pod.generation

    # ------------------------------------------------------------- snapshots

    def snapshot(self) -> ClusterSnapshot:
        with self._lock:
            return self._snapshot_locked()

    def _bump_locked(self, *, capacity: bool = False, preemption: bool = False) -> None:
        self.revision += 1
        if capacity:
            self.capacity_generation += 1
        if preemption:
            self.preemption_generation += 1

    def _node_usage_locked(self, node_id: str) -> tuple[Resource, Resource, Resource, Resource]:
        return (
            self.node_running_used.get(node_id, Resource.zero()),
            self.node_terminating_used.get(node_id, Resource.zero()),
            self.node_escrowed_release.get(node_id, Resource.zero()),
            self.node_reserved_free.get(node_id, Resource.zero()),
        )

    def _available_locked(self, node: Node) -> Resource:
        running, terminating, escrow, reserved_free = self._node_usage_locked(node.node_id)
        return Resource(
            node.capacity.cpu_millis
            - running.cpu_millis
            - terminating.cpu_millis
            - escrow.cpu_millis
            - reserved_free.cpu_millis,
            node.capacity.memory_mib
            - running.memory_mib
            - terminating.memory_mib
            - escrow.memory_mib
            - reserved_free.memory_mib,
        )

    def _snapshot_locked(self) -> ClusterSnapshot:
        node_views: dict[str, NodeView] = {}
        terminating_by_node: dict[str, list[str]] = defaultdict(list)
        running_by_node: dict[str, list[str]] = defaultdict(list)

        for pod in self.pods.values():
            if pod.node_id is None:
                continue
            if pod.status == PodStatus.TERMINATING:
                terminating_by_node[pod.node_id].append(pod.uid)
            elif pod.status == PodStatus.RUNNING:
                running_by_node[pod.node_id].append(pod.uid)

        claimed_by_node: dict[str, list[str]] = defaultdict(list)
        for victim_uid, txn_id in self.victim_owners.items():
            txn = self.transactions.get(txn_id)
            if txn is None or txn.status in (
                TxStatus.SUCCEEDED,
                TxStatus.ROLLED_BACK,
                TxStatus.FAILED,
            ):
                continue
            pod = self.pods.get(victim_uid)
            if pod is None or pod.node_id is None:
                continue
            if pod.status == PodStatus.RUNNING:
                claimed_by_node[pod.node_id].append(victim_uid)

        for node_id, node in self.nodes.items():
            running, terminating, escrow, reserved_free = self._node_usage_locked(node_id)
            available = (
                node.capacity.sub(running)
                .sub(terminating)
                .sub(escrow)
                .sub(reserved_free)
            )
            if available.cpu_millis < 0 or available.memory_mib < 0:
                raise InvariantViolation(
                    f"node {node_id} overcommitted: capacity={node.capacity.as_dict()} "
                    f"running={running.as_dict()} terminating={terminating.as_dict()} "
                    f"escrow={escrow.as_dict()} reserved_free={reserved_free.as_dict()}"
                )
            terminating_uids = tuple(sorted(terminating_by_node.get(node_id, ())))
            claimed_uids = tuple(sorted(claimed_by_node.get(node_id, ())))
            excluded = tuple(sorted(set(terminating_uids) | set(claimed_uids)))
            node_views[node_id] = NodeView(
                node_id=node_id,
                capacity=node.capacity,
                running_used=running,
                terminating_used=terminating,
                escrowed_release=escrow,
                reserved_capacity=reserved_free,
                available=available,
                running_uids=tuple(sorted(running_by_node.get(node_id, ()))),
                terminating_uids=terminating_uids,
                claimed_victim_uids=claimed_uids,
                excluded_uids=excluded,
            )

        pod_views = {uid: pod.view() for uid, pod in self.pods.items()}
        latest_record_id = self.records.snapshot()[-1].record_id if len(self.records) else None
        return ClusterSnapshot(
            revision=self.revision,
            capacity_generation=self.capacity_generation,
            preemption_generation=self.preemption_generation,
            clock_ms=self.clock.now_ms(),
            nodes=node_views,
            pods=pod_views,
            latest_record_id=latest_record_id,
        )

    def _publish_locked(
        self,
        kind: str,
        txn_id: str | None,
        node_id: str | None,
        pod_uids: tuple[str, ...],
        reason: str | None = None,
        *,
        record_event: bool = True,
    ) -> ClusterSnapshot | None:
        if record_event:
            self.caches.record_event(
                kind,
                revision=self.revision,
                clock_ms=self.clock.now_ms(),
                txn_id=txn_id,
                node_id=node_id,
                pod_uids=tuple(pod_uids),
                reason=reason,
            )
        if len(self.caches.caches) > 0:
            snapshot = self._snapshot_locked()
            self.caches.apply_snapshot(snapshot)
            return snapshot
        return None

    # ------------------------------------------------------------ preemption

    def build_plan(
        self,
        preemptor_uid: str,
        scheduler_id: str,
        *,
        target_node_id: str | None = None,
        generation: int | None = None,
        max_victims: int | None = None,
        plan_id: str | None = None,
    ) -> PreemptionPlan:
        from .planner import select_victims

        with self._lock:
            pod = self.pods[preemptor_uid]
            effective_generation = pod.generation if generation is None else generation
            snapshot = self._snapshot_locked()
            return select_victims(
                snapshot,
                pod.view(),
                scheduler_id,
                target_node_id=target_node_id,
                generation=effective_generation,
                max_victims=self.limits.max_victims_per_set if max_victims is None else max_victims,
                plan_id=plan_id,
            )

    def commit_plan(self, plan: PreemptionPlan) -> PreemptionTransaction:
        with self._lock:
            self.metrics["commit_attempts"] += 1
            if plan.base_revision != self.revision:
                snapshot = self._snapshot_locked()
                conflicts = self._plan_conflicts_locked(plan)
                self.metrics["stale_commits"] += 1
                raise StaleSnapshotError(
                    f"plan {plan.plan_id} is based on revision {plan.base_revision}, "
                    f"current revision is {self.revision}",
                    base_revision=plan.base_revision,
                    current_revision=self.revision,
                    conflicts=conflicts,
                )

            preemptor = self.pods.get(plan.preemptor_uid)
            if preemptor is None:
                raise PreemptionConflict(
                    "PREEMPTOR_NOT_FOUND", f"preemptor {plan.preemptor_uid} does not exist"
                )
            if preemptor.status != PodStatus.PENDING:
                raise PreemptionConflict(
                    "PREEMPTOR_NOT_PENDING",
                    f"preemptor {preemptor.uid} status is {preemptor.status.value}",
                )
            if plan.preemptor_generation != preemptor.generation:
                raise PreemptionConflict(
                    "PREEMPTOR_GENERATION_MISMATCH",
                    f"plan generation {plan.preemptor_generation} != pod generation "
                    f"{preemptor.generation}",
                )

            generation_key = (plan.preemptor_uid, plan.preemptor_generation)
            active_txn_id = self.active_by_generation.get(generation_key)
            if active_txn_id is not None:
                active_txn = self.transactions.get(active_txn_id)
                raise PreemptionConflict(
                    "PREEMPTOR_GENERATION_ALREADY_HAS_VALID_SET",
                    f"preemptor {plan.preemptor_uid} generation {plan.preemptor_generation} "
                    f"already owns transaction {active_txn_id} "
                    f"status={active_txn.status.value if active_txn else 'missing'}",
                    txn_id=active_txn_id,
                )

            node = self.nodes.get(plan.target_node_id)
            if node is None:
                raise PreemptionConflict(
                    "TARGET_NODE_NOT_FOUND", f"target node {plan.target_node_id} does not exist"
                )
            if len(plan.victim_uids) > self.limits.max_victims_per_set:
                raise CapacityExceeded(
                    "victim set exceeds max_victims_per_set="
                    f"{self.limits.max_victims_per_set}"
                )

            victim_pods: list[Pod] = []
            released = Resource.zero()
            for victim_uid in plan.victim_uids:
                victim = self.pods.get(victim_uid)
                if victim is None:
                    raise PreemptionConflict("VICTIM_NOT_FOUND", f"victim {victim_uid} does not exist")
                if victim.node_id != plan.target_node_id:
                    raise PreemptionConflict(
                        "VICTIM_NODE_MISMATCH",
                        f"victim {victim_uid} is on {victim.node_id}, expected {plan.target_node_id}",
                    )
                if victim.status != PodStatus.RUNNING:
                    raise PreemptionConflict(
                        "VICTIM_NOT_RUNNING",
                        f"victim {victim_uid} status is {victim.status.value}",
                    )
                if victim.priority >= preemptor.priority:
                    raise PreemptionConflict(
                        "PRIORITY_NOT_LOWER",
                        f"victim {victim_uid} priority {victim.priority} >= "
                        f"preemptor {preemptor.priority}",
                    )
                owner = self.victim_owners.get(victim_uid)
                if owner is not None:
                    raise PreemptionConflict(
                        "VICTIM_ALREADY_CLAIMED",
                        f"victim {victim_uid} is already owned by transaction {owner}",
                        victim_uid=victim_uid,
                        owner_txn_id=owner,
                    )
                victim_pods.append(victim)
                released = released.add(victim.demand)

            if released != plan.released:
                raise PreemptionConflict(
                    "RELEASED_SET_MISMATCH",
                    f"plan released {plan.released.as_dict()} does not match atomic victim sum "
                    f"{released.as_dict()}",
                )

            current_available = self._available_locked(node)
            required_release = plan.preemptor_demand.deficit(current_available)
            if not released.covers(required_release):
                raise NoViableVictims(
                    f"victim set no longer covers deficit {required_release.as_dict()} "
                    f"against available {current_available.as_dict()}"
                )
            free_reservation = plan.preemptor_demand.sub(required_release)

            txn_id = self._next_id("txn")
            record_id = self._next_id("prec")
            now_ms = self.clock.now_ms()
            record = PreemptionRecord(
                record_id=record_id,
                txn_id=txn_id,
                plan_id=plan.plan_id,
                scheduler_id=plan.scheduler_id,
                preemptor_uid=plan.preemptor_uid,
                preemptor_generation=plan.preemptor_generation,
                target_node_id=plan.target_node_id,
                victim_uids=plan.victim_uids,
                released=plan.released,
                status=TxStatus.CLAIMED.value,
                base_revision=plan.base_revision,
                commit_revision=None,
                created_at_ms=now_ms,
                updated_at_ms=now_ms,
            )
            txn = PreemptionTransaction(
                txn_id=txn_id,
                plan=plan,
                record=record,
                free_reservation=free_reservation,
            )
            self.transactions[txn_id] = txn
            self.active_by_generation[generation_key] = txn_id
            for victim in victim_pods:
                self.victim_owners[victim.uid] = txn_id
            self.node_reserved_free[plan.target_node_id] = (
                self.node_reserved_free[plan.target_node_id].add(free_reservation)
            )

            self.records.append(record)
            self.victim_sets.append(
                VictimSet(
                    set_id=self._next_id("vset"),
                    txn_id=txn_id,
                    preemptor_uid=plan.preemptor_uid,
                    preemptor_generation=plan.preemptor_generation,
                    target_node_id=plan.target_node_id,
                    victim_uids=plan.victim_uids,
                    released=plan.released,
                    status=TxStatus.CLAIMED.value,
                    created_at_ms=now_ms,
                )
            )

            self._bump_locked(preemption=True)
            record.commit_revision = self.revision
            record.updated_at_ms = self.clock.now_ms()
            self._publish_locked(
                "preemption_committed",
                txn_id,
                plan.target_node_id,
                plan.victim_uids,
                reason="atomic victim claim and generation reservation",
            )
            self.metrics["committed"] += 1
            return txn

    def _plan_conflicts_locked(self, plan: PreemptionPlan) -> list[str]:
        conflicts: list[str] = []
        for uid in plan.victim_uids:
            pod = self.pods.get(uid)
            if pod is None:
                conflicts.append(f"{uid}:missing")
            elif pod.status != PodStatus.RUNNING:
                conflicts.append(f"{uid}:{pod.status.value}")
            elif uid in self.victim_owners:
                conflicts.append(f"{uid}:claimed:{self.victim_owners[uid]}")
        key = (plan.preemptor_uid, plan.preemptor_generation)
        if key in self.active_by_generation:
            conflicts.append(
                f"preemptor-generation:{plan.preemptor_uid}:g{plan.preemptor_generation}:"
                f"{self.active_by_generation[key]}"
            )
        return conflicts

    def get_transaction(self, txn_id: str) -> PreemptionTransaction:
        with self._lock:
            txn = self.transactions.get(txn_id)
            if txn is None:
                raise KeyError(txn_id)
            return txn

    def dispatch_terminations(
        self,
        txn_id: str,
        *,
        fault: Callable[[str, int], None] | None = None,
    ) -> list[TerminationRequest]:
        """Issue idempotent termination requests in deterministic victim order."""
        requests: list[TerminationRequest] = []
        with self._lock:
            txn = self._require_active_txn_locked(txn_id)
            for index, victim_uid in enumerate(txn.plan.victim_uids):
                if fault is not None:
                    fault(victim_uid, index)
                requests.append(self.request_termination(txn_id, victim_uid))
        return requests

    def request_termination(
        self,
        txn_id: str,
        victim_uid: str,
        *,
        request_id: str | None = None,
    ) -> TerminationRequest:
        with self._lock:
            txn = self._require_active_txn_locked(txn_id)
            if victim_uid not in txn.plan.victim_uids:
                raise PreemptionConflict(
                    "VICTIM_NOT_IN_SET",
                    f"victim {victim_uid} is not in transaction {txn_id}",
                )
            pod = self.pods[victim_uid]
            if pod.termination_txn_id is not None and pod.termination_txn_id != txn_id:
                raise PreemptionConflict(
                    "VICTIM_TERMINATED_BY_OTHER_FLOW",
                    f"victim {victim_uid} already has termination flow "
                    f"{pod.termination_txn_id}",
                    victim_uid=victim_uid,
                    owner_txn_id=pod.termination_txn_id,
                )
            if pod.status == PodStatus.TERMINATING:
                return TerminationRequest(
                    request_id=pod.termination_request_id or f"term-{victim_uid}",
                    txn_id=txn_id,
                    victim_uid=victim_uid,
                    node_id=pod.node_id or txn.plan.target_node_id,
                    requested_at_ms=pod.termination_requested_at_ms or self.clock.now_ms(),
                )
            if pod.status != PodStatus.RUNNING:
                raise TransactionStateError(
                    f"victim {victim_uid} cannot receive termination in status {pod.status.value}"
                )

            actual_request_id = request_id or self._next_id("term")
            pod.status = PodStatus.TERMINATING
            pod.termination_request_id = actual_request_id
            pod.termination_txn_id = txn_id
            pod.termination_requested_at_ms = self.clock.now_ms()
            node_id = txn.plan.target_node_id
            self.node_running_used[node_id] = self.node_running_used[node_id].sub(pod.demand)
            self.node_terminating_used[node_id] = self.node_terminating_used[node_id].add(pod.demand)
            txn.status = TxStatus.TERMINATING
            txn.record.status = TxStatus.TERMINATING.value
            txn.record.termination_request_ids[victim_uid] = actual_request_id
            txn.record.updated_at_ms = self.clock.now_ms()

            self._bump_locked(capacity=True)
            self._publish_locked(
                "termination_requested",
                txn_id,
                txn.plan.target_node_id,
                (victim_uid,),
                reason="termination request accepted; pod is excluded from schedulable capacity",
            )
            self.metrics["termination_requests"] += 1
            return TerminationRequest(
                request_id=actual_request_id,
                txn_id=txn_id,
                victim_uid=victim_uid,
                node_id=txn.plan.target_node_id,
                requested_at_ms=pod.termination_requested_at_ms,
            )

    def complete_termination(self, victim_uid: str) -> Resource:
        with self._lock:
            pod = self.pods[victim_uid]
            if pod.status != PodStatus.TERMINATING:
                raise TransactionStateError(
                    f"pod {victim_uid} is {pod.status.value}, not terminating"
                )
            txn_id = pod.termination_txn_id or self.victim_owners.get(victim_uid)
            txn = self.transactions.get(txn_id) if txn_id else None
            pod.status = PodStatus.TERMINATED
            pod.terminated_at_ms = self.clock.now_ms()
            node_id = pod.node_id or (txn.plan.target_node_id if txn else None)
            if node_id is not None:
                self.node_terminating_used[node_id] = (
                    self.node_terminating_used[node_id].sub(pod.demand)
                )

            released = pod.demand
            if txn is not None and txn.status not in (
                TxStatus.FAILED,
                TxStatus.ROLLED_BACK,
            ):
                txn.escrowed_release = txn.escrowed_release.add(released)
                if node_id is not None:
                    self.node_escrowed_release[node_id] = (
                        self.node_escrowed_release[node_id].add(released)
                    )
            # A failed/rolled-back flow does not retain a directed reservation;
            # the terminated pod's capacity returns to the general ledger.
            self._bump_locked(capacity=True)
            self._publish_locked(
                "victim_terminated",
                txn_id,
                pod.node_id,
                (victim_uid,),
                reason="termination completed and resource release is reconciled",
            )
            self.metrics["terminations_completed"] += 1
            return released

    def bind_preemptor(self, txn_id: str) -> Pod:
        with self._lock:
            txn = self._require_active_txn_locked(txn_id)
            if txn.status != TxStatus.TERMINATING:
                raise TransactionStateError(
                    f"transaction {txn_id} is {txn.status.value}; expected terminating"
                )
            victim_pods = [self.pods[uid] for uid in txn.plan.victim_uids]
            if any(pod.status != PodStatus.TERMINATED for pod in victim_pods):
                raise TransactionStateError(
                    "all victims must be terminated before binding the preemptor"
                )
            if txn.escrowed_release != txn.plan.released:
                raise InvariantViolation(
                    f"escrow {txn.escrowed_release.as_dict()} != released "
                    f"{txn.plan.released.as_dict()} for {txn_id}"
                )
            preemptor = self.pods[txn.plan.preemptor_uid]
            if preemptor.status != PodStatus.PENDING:
                raise PreemptionConflict(
                    "PREEMPTOR_NOT_PENDING",
                    f"preemptor {preemptor.uid} is {preemptor.status.value}",
                )

            node = self.nodes[txn.plan.target_node_id]
            current_available = self._available_locked(node)
            projected_available = current_available.add(txn.escrowed_release).add(
                txn.free_reservation
            )
            if not projected_available.covers(preemptor.demand):
                raise InvariantViolation(
                    f"preemptor {preemptor.uid} does not fit after transaction release: "
                    f"projected={projected_available.as_dict()} demand={preemptor.demand.as_dict()}"
                )

            # Closing the escrow and adding the preemptor is one ledger update.
            self.node_escrowed_release[node.node_id] = (
                self.node_escrowed_release[node.node_id].sub(txn.escrowed_release)
            )
            self.node_reserved_free[node.node_id] = (
                self.node_reserved_free[node.node_id].sub(txn.free_reservation)
            )
            txn.escrowed_release = Resource.zero()
            txn.free_reservation = Resource.zero()
            preemptor.node_id = node.node_id
            preemptor.status = PodStatus.RUNNING
            self.node_running_used[node.node_id] = (
                self.node_running_used[node.node_id].add(preemptor.demand)
            )
            try:
                del self.waiting_pods[preemptor.uid]
            except KeyError:
                pass

            txn.status = TxStatus.SUCCEEDED
            txn.record.status = TxStatus.SUCCEEDED.value
            txn.record.updated_at_ms = self.clock.now_ms()
            key = (txn.plan.preemptor_uid, txn.plan.preemptor_generation)
            if self.active_by_generation.get(key) == txn_id:
                del self.active_by_generation[key]

            self._bump_locked(capacity=True, preemption=True)
            self._publish_locked(
                "preemptor_bound",
                txn_id,
                node.node_id,
                (preemptor.uid,) + txn.plan.victim_uids,
                reason="preemptor bound atomically to the reserved release",
            )
            self.metrics["preemptors_bound"] += 1
            return preemptor

    def abort_transaction(
        self,
        txn_id: str,
        reason: str,
        *,
        partial: bool = False,
    ) -> RollbackReport:
        with self._lock:
            txn = self.transactions.get(txn_id)
            if txn is None:
                raise KeyError(txn_id)
            if txn.status in (TxStatus.ROLLED_BACK, TxStatus.FAILED):
                if txn.rollback_report is not None:
                    return txn.rollback_report
            if txn.status == TxStatus.SUCCEEDED:
                raise TransactionStateError("cannot roll back a succeeded preemption")

            restored: list[str] = []
            retained: list[str] = []
            released_escrow_uids: list[str] = []

            for victim_uid in txn.plan.victim_uids:
                pod = self.pods[victim_uid]
                owner = self.victim_owners.get(victim_uid)
                if pod.status == PodStatus.RUNNING and owner == txn_id:
                    del self.victim_owners[victim_uid]
                    restored.append(victim_uid)
                elif pod.status in (PodStatus.TERMINATING, PodStatus.TERMINATED):
                    if pod.termination_txn_id == txn_id or owner == txn_id:
                        retained.append(victim_uid)
                        if pod.status == PodStatus.TERMINATED:
                            released_escrow_uids.append(victim_uid)

            node_id = txn.plan.target_node_id
            if not txn.escrowed_release.is_zero():
                self.node_escrowed_release[node_id] = (
                    self.node_escrowed_release[node_id].sub(txn.escrowed_release)
                )
                txn.escrowed_release = Resource.zero()
            if not txn.free_reservation.is_zero():
                self.node_reserved_free[node_id] = (
                    self.node_reserved_free[node_id].sub(txn.free_reservation)
                )
                txn.free_reservation = Resource.zero()

            key = (txn.plan.preemptor_uid, txn.plan.preemptor_generation)
            if self.active_by_generation.get(key) == txn_id:
                del self.active_by_generation[key]

            final_status = (
                TxStatus.FAILED
                if partial or retained or released_escrow_uids
                else TxStatus.ROLLED_BACK
            )
            txn.status = final_status
            txn.record.status = final_status.value
            txn.record.failure_reason = reason
            txn.record.restored_uids = tuple(restored)
            txn.record.retained_terminating_uids = tuple(retained)
            txn.record.updated_at_ms = self.clock.now_ms()

            self.victim_sets.append(
                VictimSet(
                    set_id=self._next_id("vset-final"),
                    txn_id=txn_id,
                    preemptor_uid=txn.plan.preemptor_uid,
                    preemptor_generation=txn.plan.preemptor_generation,
                    target_node_id=txn.plan.target_node_id,
                    victim_uids=txn.plan.victim_uids,
                    released=txn.plan.released,
                    status=final_status.value,
                    created_at_ms=self.clock.now_ms(),
                )
            )

            self._bump_locked(
                capacity=bool(retained or released_escrow_uids or not txn.escrowed_release.is_zero()),
                preemption=True,
            )
            report = RollbackReport(
                txn_id=txn_id,
                status=final_status.value,
                reason=reason,
                restored_uids=tuple(restored),
                retained_terminating_uids=tuple(retained),
                released_escrow_uids=tuple(released_escrow_uids),
                cache_revision=self.revision,
                clock_ms=self.clock.now_ms(),
            )
            txn.rollback_report = report
            self._publish_locked(
                "preemption_rollback",
                txn_id,
                txn.plan.target_node_id,
                tuple(restored) + tuple(retained),
                reason=reason,
            )
            self.metrics["rollbacks"] += 1
            return report

    def _require_active_txn_locked(self, txn_id: str) -> PreemptionTransaction:
        txn = self.transactions.get(txn_id)
        if txn is None:
            raise KeyError(txn_id)
        if txn.status not in (TxStatus.CLAIMED, TxStatus.TERMINATING):
            raise TransactionStateError(
                f"transaction {txn_id} is {txn.status.value}, not active"
            )
        return txn

    # ----------------------------------------------------------- normal work

    def schedule_pod(self, pod: Pod, preferred_node_id: str | None = None) -> str:
        with self._lock:
            if pod.uid not in self.pods:
                self.add_pod(pod, bump_revision=False)
            current = self.pods[pod.uid]
            if current.status == PodStatus.RUNNING and current.node_id:
                return current.node_id
            if current.status != PodStatus.PENDING:
                raise TransactionStateError(
                    f"pod {pod.uid} cannot schedule from status {current.status.value}"
                )

            if preferred_node_id is not None:
                node = self.nodes[preferred_node_id]
                if not self._available_locked(node).covers(current.demand):
                    raise NoViableNode(
                        f"preferred node {preferred_node_id} cannot fit {current.uid}"
                    )
                chosen = node
            else:
                chosen = None
                for node in sorted(self.nodes.values(), key=lambda item: item.node_id):
                    if self._available_locked(node).covers(current.demand):
                        chosen = node
                        break
                if chosen is None:
                    raise NoViableNode(f"no node can fit pod {current.uid}")

            current.node_id = chosen.node_id
            current.status = PodStatus.RUNNING
            self.node_running_used[chosen.node_id] = (
                self.node_running_used[chosen.node_id].add(current.demand)
            )
            try:
                del self.waiting_pods[current.uid]
            except KeyError:
                pass
            self._bump_locked(capacity=True)
            self._publish_locked(
                "normal_pod_bound", None, chosen.node_id, (current.uid,),
                reason="unaffected/normal workload scheduled",
                record_event=False,
            )
            self.metrics["normal_scheduled"] += 1
            return chosen.node_id

    # ------------------------------------------------------------- auditing

    def validate_invariants(self) -> list[str]:
        with self._lock:
            return self._validate_invariants_locked()

    def assert_valid(self) -> None:
        violations = self.validate_invariants()
        if violations:
            raise InvariantViolation("; ".join(violations))

    def _validate_invariants_locked(self) -> list[str]:
        violations: list[str] = []
        limits = self.limits
        if len(self.nodes) > limits.max_nodes:
            violations.append("node count exceeds limit")
        if len(self.pods) > limits.max_pods:
            violations.append("pod count exceeds limit")
        if len(self.waiting_pods) > limits.max_waiting_pods:
            violations.append("waiting pod count exceeds limit")
        if len(self.records) > limits.max_preemption_records:
            violations.append("record ring exceeds cap")
        if len(self.victim_sets) > limits.max_victim_sets:
            violations.append("victim-set ring exceeds cap")
        if len(self.transactions) > limits.max_transactions:
            violations.append("transaction map exceeds cap")
        if len(self.caches.caches) > limits.max_scheduler_caches:
            violations.append("cache count exceeds cap")

        snapshot = self._snapshot_locked()
        expected_running: dict[str, Resource] = defaultdict(Resource.zero)
        expected_terminating: dict[str, Resource] = defaultdict(Resource.zero)
        for pod in self.pods.values():
            if pod.node_id is None:
                continue
            if pod.status == PodStatus.RUNNING:
                expected_running[pod.node_id] = expected_running[pod.node_id].add(pod.demand)
            elif pod.status == PodStatus.TERMINATING:
                expected_terminating[pod.node_id] = expected_terminating[pod.node_id].add(pod.demand)
        expected_escrow: dict[str, Resource] = defaultdict(Resource.zero)
        expected_reserved: dict[str, Resource] = defaultdict(Resource.zero)
        for txn in self.transactions.values():
            if txn.status in (TxStatus.SUCCEEDED, TxStatus.ROLLED_BACK, TxStatus.FAILED):
                continue
            expected_escrow[txn.plan.target_node_id] = expected_escrow[txn.plan.target_node_id].add(
                txn.escrowed_release
            )
            expected_reserved[txn.plan.target_node_id] = expected_reserved[txn.plan.target_node_id].add(
                txn.free_reservation
            )
        for node_id in self.nodes:
            ledger_pairs = (
                ("running", self.node_running_used.get(node_id, Resource.zero()), expected_running[node_id]),
                ("terminating", self.node_terminating_used.get(node_id, Resource.zero()), expected_terminating[node_id]),
                ("escrow", self.node_escrowed_release.get(node_id, Resource.zero()), expected_escrow[node_id]),
                ("reserved_free", self.node_reserved_free.get(node_id, Resource.zero()), expected_reserved[node_id]),
            )
            for ledger_name, actual, expected in ledger_pairs:
                if actual != expected:
                    violations.append(
                        f"{node_id}: {ledger_name} counter mismatch actual={actual.as_dict()} "
                        f"expected={expected.as_dict()}"
                    )
        for node_id, view in snapshot.nodes.items():
            recomputed_available = view.capacity.sub(view.running_used).sub(
                view.terminating_used
            ).sub(view.escrowed_release).sub(view.reserved_capacity)
            if recomputed_available != view.available:
                violations.append(f"{node_id}: available ledger mismatch")
            if view.available.cpu_millis < 0 or view.available.memory_mib < 0:
                violations.append(f"{node_id}: negative available capacity")

        for key, txn_id in self.active_by_generation.items():
            txn = self.transactions.get(txn_id)
            if txn is None:
                violations.append(f"active generation {key} points to missing txn {txn_id}")
                continue
            if (txn.plan.preemptor_uid, txn.plan.preemptor_generation) != key:
                violations.append(f"active generation key {key} does not match txn {txn_id}")
            if txn.status in (TxStatus.SUCCEEDED, TxStatus.ROLLED_BACK, TxStatus.FAILED):
                violations.append(f"terminal txn {txn_id} remains active for {key}")

        for victim_uid, txn_id in self.victim_owners.items():
            txn = self.transactions.get(txn_id)
            pod = self.pods.get(victim_uid)
            if txn is None:
                violations.append(f"victim {victim_uid} owner {txn_id} missing")
                continue
            if victim_uid not in txn.plan.victim_uids:
                violations.append(f"victim {victim_uid} not in owner txn {txn_id}")
            if pod is not None and pod.termination_txn_id not in (None, txn_id):
                violations.append(
                    f"victim {victim_uid} has conflicting termination owner "
                    f"{pod.termination_txn_id} != {txn_id}"
                )

        for uid, pod in self.pods.items():
            if pod.node_id is not None and pod.node_id not in self.nodes:
                violations.append(f"pod {uid} references missing node {pod.node_id}")
            if pod.status == PodStatus.TERMINATING and pod.termination_request_id is None:
                violations.append(f"terminating pod {uid} lacks termination request")

        for scheduler_id, issues in self.caches.all_consistency_issues(snapshot).items():
            violations.extend(f"cache {scheduler_id}: {issue}" for issue in issues)
        return violations

    def memory_report(self) -> dict[str, Any]:
        with self._lock:
            snapshot = self._snapshot_locked()
            estimated_bytes = (
                estimate_object_bytes(self.nodes)
                + estimate_object_bytes(self.pods)
                + estimate_object_bytes(self.waiting_pods.snapshot())
                + estimate_object_bytes(self.records.snapshot())
                + estimate_object_bytes(self.victim_sets.snapshot())
                + estimate_object_bytes(list(self.transactions.values()))
            )
            return {
                "limits": self.limits.as_dict(),
                "counts": {
                    "nodes": len(self.nodes),
                    "pods": len(self.pods),
                    "waiting_pods": len(self.waiting_pods),
                    "preemption_records": len(self.records),
                    "preemption_records_total_added": self.records.total_added,
                    "preemption_records_evicted": self.records.evicted,
                    "victim_sets": len(self.victim_sets),
                    "victim_sets_total_added": self.victim_sets.total_added,
                    "victim_sets_evicted": self.victim_sets.evicted,
                    "transactions": len(self.transactions),
                    "transactions_evicted": self.transactions.evicted,
                    "active_generation_index": len(self.active_by_generation),
                    "victim_ownership": len(self.victim_owners),
                    "cache_events": len(self.caches.events),
                    "cache_events_evicted": self.caches.events.evicted,
                    "cache_schedulers": len(self.caches.caches),
                },
                "estimated_model_bytes": estimated_bytes + self.caches.events.bytes_used,
                "cache": self.caches.report(),
                "revision": self.revision,
                "capacity_generation": self.capacity_generation,
                "preemption_generation": self.preemption_generation,
                "snapshot_available": {
                    node_id: view.available.as_dict() for node_id, view in snapshot.nodes.items()
                },
            }


def _safe_memory_size(item: Any) -> int:
    method = getattr(item, "memory_size", None)
    if callable(method):
        try:
            return int(method())
        except Exception:
            return 128
    return 128
