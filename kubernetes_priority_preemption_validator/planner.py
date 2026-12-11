"""Deterministic victim selection from an immutable scheduler snapshot."""

from __future__ import annotations

from typing import Any

from .errors import NoViableVictims
from .models import ClusterSnapshot, PodView, PreemptionPlan, Resource


def _attribute(obj: Any, name: str) -> Any:
    return getattr(obj, name)


def select_victims(
    snapshot: ClusterSnapshot,
    preemptor: PodView | Any,
    scheduler_id: str,
    *,
    target_node_id: str | None = None,
    generation: int | None = None,
    max_victims: int = 64,
    plan_id: str | None = None,
) -> PreemptionPlan:
    """Select the lowest-priority deterministic victim prefix on one node.

    The selector is intentionally pure: it reads one snapshot and does not
    claim anything.  Two schedulers using the same revision therefore construct
    the same victim group, which is the race the coordinator must serialize.
    """
    preemptor_uid = _attribute(preemptor, "uid")
    preemptor_generation = int(generation if generation is not None else _attribute(preemptor, "generation"))
    demand = Resource(
        int(_attribute(preemptor, "cpu_millis")),
        int(_attribute(preemptor, "memory_mib")),
    )
    target = target_node_id or _attribute(preemptor, "node_id")
    if target is None:
        raise NoViableVictims(f"no target node for preemptor {preemptor_uid}")
    if target not in snapshot.nodes:
        raise NoViableVictims(f"target node {target} is absent from snapshot revision {snapshot.revision}")

    node_view = snapshot.node(target)
    deficit = demand.deficit(node_view.available)
    if deficit.is_zero():
        raise NoViableVictims(
            f"preemptor {preemptor_uid} already fits on {target}; no victim set is required"
        )

    excluded = set(node_view.excluded_uids)
    candidates: list[PodView] = []
    for pod in snapshot.pods.values():
        if pod.node_id != target:
            continue
        if pod.status.value != "running":
            continue
        if not pod.preemptible:
            continue
        if pod.priority >= int(_attribute(preemptor, "priority")):
            continue
        if pod.uid in excluded:
            continue
        candidates.append(pod)

    candidates.sort(key=lambda pod: (pod.priority, pod.uid))
    selected: list[PodView] = []
    released = Resource.zero()
    for candidate in candidates:
        if len(selected) >= max_victims:
            raise NoViableVictims(f"victim set exceeds max_victims={max_victims}")
        selected.append(candidate)
        released = released.add(candidate.demand)
        if released.covers(deficit):
            break

    if not released.covers(deficit):
        raise NoViableVictims(
            f"insufficient lower-priority capacity on {target}: deficit={deficit.as_dict()} "
            f"released={released.as_dict()}"
        )

    victim_uids = tuple(pod.uid for pod in selected)
    if plan_id is None:
        plan_id = (
            f"plan:{scheduler_id}:{preemptor_uid}:g{preemptor_generation}:"
            f"rev{snapshot.revision}:{'-'.join(victim_uids)}"
        )
    return PreemptionPlan(
        plan_id=plan_id,
        scheduler_id=scheduler_id,
        preemptor_uid=preemptor_uid,
        preemptor_generation=preemptor_generation,
        target_node_id=target,
        victim_uids=victim_uids,
        released=released,
        preemptor_demand=demand,
        deficit=deficit,
        base_revision=snapshot.revision,
        capacity_generation=snapshot.capacity_generation,
        record_generation=snapshot.preemption_generation,
        created_at_ms=snapshot.clock_ms,
    )


def plan_for_mixed_generations(
    capacity_snapshot: ClusterSnapshot,
    record_generation: int,
    *args: Any,
    **kwargs: Any,
) -> PreemptionPlan:
    """Build a plan from one capacity view and a different record cycle.

    This helper models the dangerous input condition where cluster capacity and
    preemption records were observed in different scheduling cycles.  The
    coordinator still validates the commit against its current authoritative
    revision and ownership state.
    """
    plan = select_victims(capacity_snapshot, *args, **kwargs)
    object.__setattr__(plan, "record_generation", record_generation)
    return plan
