"""Bounded scheduler/node caches and cross-scheduler reconciliation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .bounded import BoundedLRUMap, BoundedRing, BoundedSet
from .models import CacheEvent, ClusterSnapshot, MemoryLimits, NodeView, Resource


@dataclass(slots=True)
class NodeCache:
    node_id: str
    max_excluded_pods: int
    revision: int = 0
    capacity: Resource = field(default_factory=Resource.zero)
    running_used: Resource = field(default_factory=Resource.zero)
    terminating_used: Resource = field(default_factory=Resource.zero)
    escrowed_release: Resource = field(default_factory=Resource.zero)
    reserved_capacity: Resource = field(default_factory=Resource.zero)
    available: Resource = field(default_factory=Resource.zero)
    excluded: BoundedSet[str] = field(init=False)

    def __post_init__(self) -> None:
        self.excluded = BoundedSet(self.max_excluded_pods)

    def apply_view(self, revision: int, view: NodeView) -> None:
        self.revision = revision
        self.capacity = view.capacity
        self.running_used = view.running_used
        self.terminating_used = view.terminating_used
        self.escrowed_release = view.escrowed_release
        self.reserved_capacity = view.reserved_capacity
        self.available = view.available
        self.excluded.clear()
        for uid in view.excluded_uids:
            self.excluded.add(uid)

    def is_excluded(self, pod_uid: str) -> bool:
        return pod_uid in self.excluded

    def can_fit(self, demand: Resource) -> bool:
        return self.available.covers(demand)

    def consistency_issues(self, view: NodeView) -> list[str]:
        issues: list[str] = []
        for name, actual, expected in (
            ("capacity", self.capacity, view.capacity),
            ("running_used", self.running_used, view.running_used),
            ("terminating_used", self.terminating_used, view.terminating_used),
            ("escrowed_release", self.escrowed_release, view.escrowed_release),
            ("reserved_capacity", self.reserved_capacity, view.reserved_capacity),
            ("available", self.available, view.available),
        ):
            if actual != expected:
                issues.append(f"{name} mismatch: cache={actual.as_dict()} authoritative={expected.as_dict()}")
        cached_excluded = set(self.excluded.snapshot())
        authoritative_excluded = set(view.excluded_uids)
        if cached_excluded != authoritative_excluded:
            issues.append(
                "excluded set mismatch: "
                f"missing={sorted(authoritative_excluded - cached_excluded)} "
                f"stale={sorted(cached_excluded - authoritative_excluded)}"
            )
        return issues

    def memory_size(self) -> int:
        return 160 + len(self.node_id.encode()) + sum(
            len(uid.encode()) for uid in self.excluded.snapshot()
        )


@dataclass(slots=True)
class SchedulerCache:
    scheduler_id: str
    limits: MemoryLimits
    nodes: BoundedLRUMap[str, NodeCache] = field(init=False)
    applied_revision: int = 0
    snapshot_count: int = 0

    def __post_init__(self) -> None:
        self.nodes = BoundedLRUMap(self.limits.max_nodes_per_cache)

    def apply_snapshot(self, snapshot: ClusterSnapshot) -> None:
        for node_id, view in snapshot.nodes.items():
            node_cache = self.nodes.get(node_id)
            if node_cache is None:
                node_cache = NodeCache(node_id, self.limits.max_excluded_pods_per_node)
                self.nodes[node_id] = node_cache
            node_cache.apply_view(snapshot.revision, view)
        self.applied_revision = snapshot.revision
        self.snapshot_count += 1

    def consistency_issues(self, snapshot: ClusterSnapshot) -> list[str]:
        issues: list[str] = []
        for node_id, view in snapshot.nodes.items():
            node_cache = self.nodes.get(node_id)
            if node_cache is None:
                issues.append(f"missing node cache for {node_id}")
                continue
            issues.extend(f"{node_id}: {issue}" for issue in node_cache.consistency_issues(view))
        if self.applied_revision != snapshot.revision:
            issues.append(
                f"applied revision {self.applied_revision} != snapshot revision {snapshot.revision}"
            )
        return issues

    def excluded_uids(self, node_id: str) -> list[str]:
        node_cache = self.nodes.get(node_id)
        return node_cache.excluded.snapshot() if node_cache is not None else []

    def available(self, node_id: str) -> Resource | None:
        node_cache = self.nodes.get(node_id)
        return node_cache.available if node_cache is not None else None

    def memory_size(self) -> int:
        return 256 + len(self.scheduler_id.encode()) + sum(
            node.memory_size() for node in self.nodes.values()
        )


class CacheRegistry:
    """Owns bounded scheduler caches and the bounded cache-event ring."""

    def __init__(self, limits: MemoryLimits | None = None) -> None:
        self.limits = limits or MemoryLimits()
        self.caches = BoundedLRUMap[str, SchedulerCache](self.limits.max_scheduler_caches)
        self.events = BoundedRing[CacheEvent](self.limits.max_cache_events)
        self.sequence = 0

    def attach(self, scheduler_id: str) -> SchedulerCache:
        existing = self.caches.get(scheduler_id)
        if existing is not None:
            return existing
        cache = SchedulerCache(scheduler_id, self.limits)
        self.caches[scheduler_id] = cache
        return cache

    def record_event(
        self,
        kind: str,
        *,
        revision: int,
        clock_ms: int,
        txn_id: str | None = None,
        node_id: str | None = None,
        pod_uids: tuple[str, ...] = (),
        reason: str | None = None,
    ) -> CacheEvent:
        self.sequence += 1
        event = CacheEvent(
            sequence=self.sequence,
            kind=kind,
            txn_id=txn_id,
            revision=revision,
            clock_ms=clock_ms,
            node_id=node_id,
            pod_uids=tuple(pod_uids),
            reason=reason,
        )
        self.events.append(event)
        return event

    def apply_snapshot(self, snapshot: ClusterSnapshot) -> None:
        for cache in self.caches.values():
            cache.apply_snapshot(snapshot)

    def all_consistency_issues(self, snapshot: ClusterSnapshot) -> dict[str, list[str]]:
        return {
            scheduler_id: cache.consistency_issues(snapshot)
            for scheduler_id, cache in self.caches.items()
            if cache.consistency_issues(snapshot)
        }

    def cache_ids(self) -> list[str]:
        return list(self.caches.keys())

    def report(self) -> dict[str, Any]:
        return {
            "cache_count": len(self.caches),
            "cache_capacity": self.limits.max_scheduler_caches,
            "event_count": len(self.events),
            "event_capacity": self.limits.max_cache_events,
            "event_total_added": self.events.total_added,
            "event_evicted": self.events.evicted,
            "estimated_bytes": sum(cache.memory_size() for cache in self.caches.values())
            + self.events.bytes_used,
            "caches": {
                scheduler_id: {
                    "applied_revision": cache.applied_revision,
                    "node_count": len(cache.nodes),
                    "node_capacity": self.limits.max_nodes_per_cache,
                    "snapshot_count": cache.snapshot_count,
                    "excluded_by_node": {
                        node_id: len(node_cache.excluded)
                        for node_id, node_cache in cache.nodes.items()
                    },
                }
                for scheduler_id, cache in self.caches.items()
            },
        }
