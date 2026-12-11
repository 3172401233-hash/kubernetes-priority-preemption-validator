"""Domain model for priority preemption races and transactional reservations."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Mapping


class PodStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    TERMINATING = "terminating"
    TERMINATED = "terminated"


class TxStatus(str, Enum):
    CLAIMED = "claimed"
    TERMINATING = "terminating"
    SUCCEEDED = "succeeded"
    ROLLED_BACK = "rolled_back"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class Resource:
    """Two-dimensional resource vector. CPU is stored in milli-CPUs."""

    cpu_millis: int = 0
    memory_mib: int = 0

    def __post_init__(self) -> None:
        if self.cpu_millis < 0 or self.memory_mib < 0:
            raise ValueError("resource quantities must be non-negative")

    @classmethod
    def zero(cls) -> "Resource":
        return cls(0, 0)

    def add(self, other: "Resource") -> "Resource":
        return Resource(self.cpu_millis + other.cpu_millis, self.memory_mib + other.memory_mib)

    def sub(self, other: "Resource") -> "Resource":
        return Resource(self.cpu_millis - other.cpu_millis, self.memory_mib - other.memory_mib)

    def __add__(self, other: "Resource") -> "Resource":
        return self.add(other)

    def __sub__(self, other: "Resource") -> "Resource":
        return self.sub(other)

    def __le__(self, other: object) -> bool:
        if not isinstance(other, Resource):
            return NotImplemented
        return self.cpu_millis <= other.cpu_millis and self.memory_mib <= other.memory_mib

    def covers(self, need: "Resource") -> bool:
        return self.cpu_millis >= need.cpu_millis and self.memory_mib >= need.memory_mib

    def deficit(self, available: "Resource") -> "Resource":
        return Resource(
            max(0, self.cpu_millis - available.cpu_millis),
            max(0, self.memory_mib - available.memory_mib),
        )

    def is_zero(self) -> bool:
        return self.cpu_millis == 0 and self.memory_mib == 0

    def as_dict(self) -> dict[str, int]:
        return {"cpu_millis": self.cpu_millis, "memory_mib": self.memory_mib}

    def memory_size(self) -> int:
        return 72


@dataclass(frozen=True, slots=True)
class MemoryLimits:
    """Hard entry caps for every state structure named in the task."""

    max_nodes: int = 128
    max_pods: int = 4096
    max_waiting_pods: int = 1024
    max_preemption_records: int = 2048
    max_victim_sets: int = 1024
    max_victims_per_set: int = 64
    max_transactions: int = 1024
    max_scheduler_caches: int = 16
    max_nodes_per_cache: int = 128
    max_excluded_pods_per_node: int = 256
    max_cache_events: int = 4096
    max_chaos_seeds: int = 128
    convergence_deadline_ms: int = 5000
    throughput_min_ratio: float = 0.80
    p99_max_ratio: float = 1.15

    def as_dict(self) -> dict[str, int | float]:
        return {
            key: getattr(self, key)
            for key in (
                "max_nodes",
                "max_pods",
                "max_waiting_pods",
                "max_preemption_records",
                "max_victim_sets",
                "max_victims_per_set",
                "max_transactions",
                "max_scheduler_caches",
                "max_nodes_per_cache",
                "max_excluded_pods_per_node",
                "max_cache_events",
                "max_chaos_seeds",
                "convergence_deadline_ms",
                "throughput_min_ratio",
                "p99_max_ratio",
            )
        }


@dataclass(slots=True)
class Pod:
    uid: str
    name: str
    namespace: str = "default"
    priority: int = 0
    cpu_millis: int = 1000
    memory_mib: int = 1024
    node_id: str | None = None
    status: PodStatus = PodStatus.PENDING
    generation: int = 1
    preemptible: bool = True
    termination_request_id: str | None = None
    termination_txn_id: str | None = None
    termination_requested_at_ms: int | None = None
    terminated_at_ms: int | None = None
    created_at_ms: int = 0
    labels: dict[str, str] = field(default_factory=dict)

    @property
    def demand(self) -> Resource:
        return Resource(self.cpu_millis, self.memory_mib)

    def memory_size(self) -> int:
        return (
            224
            + len(self.uid.encode())
            + len(self.name.encode())
            + len(self.namespace.encode())
            + sum(len(k.encode()) + len(v.encode()) for k, v in self.labels.items())
        )

    def view(self) -> "PodView":
        return PodView(
            uid=self.uid,
            name=self.name,
            namespace=self.namespace,
            priority=self.priority,
            cpu_millis=self.cpu_millis,
            memory_mib=self.memory_mib,
            node_id=self.node_id,
            status=self.status,
            generation=self.generation,
            preemptible=self.preemptible,
            termination_txn_id=self.termination_txn_id,
        )


@dataclass(frozen=True, slots=True)
class PodView:
    uid: str
    name: str
    namespace: str
    priority: int
    cpu_millis: int
    memory_mib: int
    node_id: str | None
    status: PodStatus
    generation: int
    preemptible: bool
    termination_txn_id: str | None

    @property
    def demand(self) -> Resource:
        return Resource(self.cpu_millis, self.memory_mib)

    @classmethod
    def from_pod(cls, pod: Pod) -> "PodView":
        return pod.view()


@dataclass(slots=True)
class Node:
    node_id: str
    capacity: Resource
    ready: bool = True
    labels: dict[str, str] = field(default_factory=dict)

    def memory_size(self) -> int:
        return 128 + len(self.node_id.encode()) + sum(
            len(k.encode()) + len(v.encode()) for k, v in self.labels.items()
        )


@dataclass(frozen=True, slots=True)
class NodeView:
    node_id: str
    capacity: Resource
    running_used: Resource
    terminating_used: Resource
    escrowed_release: Resource
    reserved_capacity: Resource
    available: Resource
    running_uids: tuple[str, ...]
    terminating_uids: tuple[str, ...]
    claimed_victim_uids: tuple[str, ...]
    excluded_uids: tuple[str, ...]

    def as_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "capacity": self.capacity.as_dict(),
            "running_used": self.running_used.as_dict(),
            "terminating_used": self.terminating_used.as_dict(),
            "escrowed_release": self.escrowed_release.as_dict(),
            "reserved_capacity": self.reserved_capacity.as_dict(),
            "available": self.available.as_dict(),
            "running_uids": list(self.running_uids),
            "terminating_uids": list(self.terminating_uids),
            "claimed_victim_uids": list(self.claimed_victim_uids),
            "excluded_uids": list(self.excluded_uids),
        }


@dataclass(frozen=True, slots=True)
class ClusterSnapshot:
    revision: int
    capacity_generation: int
    preemption_generation: int
    clock_ms: int
    nodes: Mapping[str, NodeView]
    pods: Mapping[str, PodView]
    latest_record_id: str | None

    def node(self, node_id: str) -> NodeView:
        return self.nodes[node_id]

    def available(self, node_id: str) -> Resource:
        return self.nodes[node_id].available

    def as_dict(self) -> dict[str, Any]:
        return {
            "revision": self.revision,
            "capacity_generation": self.capacity_generation,
            "preemption_generation": self.preemption_generation,
            "clock_ms": self.clock_ms,
            "latest_record_id": self.latest_record_id,
            "nodes": {node_id: view.as_dict() for node_id, view in self.nodes.items()},
            "pods": {uid: pod.__dict__ if hasattr(pod, "__dict__") else {
                key: getattr(pod, key) for key in PodView.__slots__
            } for uid, pod in self.pods.items()},
        }


@dataclass(frozen=True, slots=True)
class PreemptionPlan:
    plan_id: str
    scheduler_id: str
    preemptor_uid: str
    preemptor_generation: int
    target_node_id: str
    victim_uids: tuple[str, ...]
    released: Resource
    preemptor_demand: Resource
    deficit: Resource
    base_revision: int
    capacity_generation: int
    record_generation: int
    created_at_ms: int
    policy: str = "deterministic-priority-first-fit"

    def memory_size(self) -> int:
        return 256 + sum(len(uid.encode()) for uid in self.victim_uids)


@dataclass(slots=True)
class PreemptionRecord:
    record_id: str
    txn_id: str
    plan_id: str
    scheduler_id: str
    preemptor_uid: str
    preemptor_generation: int
    target_node_id: str
    victim_uids: tuple[str, ...]
    released: Resource
    status: str
    base_revision: int
    commit_revision: int | None
    created_at_ms: int
    updated_at_ms: int
    termination_request_ids: dict[str, str] = field(default_factory=dict)
    failure_reason: str | None = None
    restored_uids: tuple[str, ...] = ()
    retained_terminating_uids: tuple[str, ...] = ()

    def memory_size(self) -> int:
        return (
            320
            + sum(len(uid.encode()) for uid in self.victim_uids)
            + sum(len(k.encode()) + len(v.encode()) for k, v in self.termination_request_ids.items())
        )


@dataclass(frozen=True, slots=True)
class VictimSet:
    set_id: str
    txn_id: str
    preemptor_uid: str
    preemptor_generation: int
    target_node_id: str
    victim_uids: tuple[str, ...]
    released: Resource
    status: str
    created_at_ms: int

    def memory_size(self) -> int:
        return 220 + sum(len(uid.encode()) for uid in self.victim_uids)


@dataclass(slots=True)
class PreemptionTransaction:
    txn_id: str
    plan: PreemptionPlan
    record: PreemptionRecord
    status: TxStatus = TxStatus.CLAIMED
    escrowed_release: Resource = field(default_factory=Resource.zero)
    free_reservation: Resource = field(default_factory=Resource.zero)
    rollback_report: "RollbackReport | None" = None

    @property
    def victim_uids(self) -> tuple[str, ...]:
        return self.plan.victim_uids


@dataclass(frozen=True, slots=True)
class TerminationRequest:
    request_id: str
    txn_id: str
    victim_uid: str
    node_id: str
    requested_at_ms: int


@dataclass(frozen=True, slots=True)
class RollbackReport:
    txn_id: str
    status: str
    reason: str
    restored_uids: tuple[str, ...]
    retained_terminating_uids: tuple[str, ...]
    released_escrow_uids: tuple[str, ...]
    cache_revision: int
    clock_ms: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "txn_id": self.txn_id,
            "status": self.status,
            "reason": self.reason,
            "restored_uids": list(self.restored_uids),
            "retained_terminating_uids": list(self.retained_terminating_uids),
            "released_escrow_uids": list(self.released_escrow_uids),
            "cache_revision": self.cache_revision,
            "clock_ms": self.clock_ms,
        }


@dataclass(frozen=True, slots=True)
class CacheEvent:
    sequence: int
    kind: str
    txn_id: str | None
    revision: int
    clock_ms: int
    node_id: str | None
    pod_uids: tuple[str, ...]
    reason: str | None = None

    def memory_size(self) -> int:
        return 160 + sum(len(uid.encode()) for uid in self.pod_uids)
