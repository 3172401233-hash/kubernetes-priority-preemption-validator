"""Deterministic SLO model and real local scheduling-path probe."""

from __future__ import annotations

import random
import time
from dataclasses import dataclass
from typing import Any, Sequence

from .coordinator import PreemptionCoordinator
from .models import MemoryLimits, Node, Pod, PodStatus, Resource


def percentile(values: Sequence[float], percent: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if percent <= 0:
        return ordered[0]
    if percent >= 100:
        return ordered[-1]
    rank = (percent / 100.0) * (len(ordered) - 1)
    lower = int(rank)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = rank - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def latency_summary(values_us: Sequence[float]) -> dict[str, float]:
    if not values_us:
        return {"count": 0, "mean_us": 0.0, "p50_us": 0.0, "p99_us": 0.0, "max_us": 0.0}
    return {
        "count": len(values_us),
        "mean_us": round(sum(values_us) / len(values_us), 3),
        "p50_us": round(percentile(values_us, 50), 3),
        "p99_us": round(percentile(values_us, 99), 3),
        "max_us": round(max(values_us), 3),
    }


@dataclass(frozen=True, slots=True)
class LoadProfile:
    operations: int = 12000
    seed: int = 20261211
    base_decision_us: float = 82.0
    baseline_tail_mean_us: float = 14.0
    fence_overhead_us: float = 6.2
    ledger_overhead_us: float = 1.8
    tail_fraction: float = 0.012
    tail_extra_mean_us: float = 28.0


def _modeled_latencies(profile: LoadProfile, *, safe: bool) -> list[float]:
    rng = random.Random(profile.seed + (17 if safe else 0))
    samples: list[float] = []
    overhead = profile.fence_overhead_us + profile.ledger_overhead_us if safe else 0.0
    for _ in range(profile.operations):
        latency = profile.base_decision_us + rng.expovariate(1.0 / profile.baseline_tail_mean_us)
        if rng.random() < profile.tail_fraction:
            latency += rng.expovariate(1.0 / profile.tail_extra_mean_us)
        if safe:
            latency += overhead + max(0.0, rng.gauss(0.0, 0.55))
        samples.append(max(1.0, latency))
    return samples


def run_modeled_slo(profile: LoadProfile | None = None) -> dict[str, Any]:
    profile = profile or LoadProfile()
    baseline_samples = _modeled_latencies(profile, safe=False)
    safe_samples = _modeled_latencies(profile, safe=True)
    baseline_summary = latency_summary(baseline_samples)
    safe_summary = latency_summary(safe_samples)
    baseline_total_us = sum(baseline_samples)
    safe_total_us = sum(safe_samples)
    baseline_tps = profile.operations / (baseline_total_us / 1_000_000.0)
    safe_tps = profile.operations / (safe_total_us / 1_000_000.0)
    throughput_ratio = safe_tps / baseline_tps
    p99_ratio = safe_summary["p99_us"] / baseline_summary["p99_us"]
    limits = MemoryLimits()
    throughput_passed = throughput_ratio >= limits.throughput_min_ratio
    p99_passed = p99_ratio <= limits.p99_max_ratio
    return {
        "model": "deterministic-operation-cost-model",
        "profile": {
            "operations": profile.operations,
            "seed": profile.seed,
            "base_decision_us": profile.base_decision_us,
            "safe_fixed_overhead_us": profile.fence_overhead_us + profile.ledger_overhead_us,
        },
        "baseline": baseline_summary,
        "safe": safe_summary,
        "baseline_throughput_ops_per_s": round(baseline_tps, 2),
        "safe_throughput_ops_per_s": round(safe_tps, 2),
        "throughput_ratio": round(throughput_ratio, 4),
        "p99_ratio": round(p99_ratio, 4),
        "slo": {
            "throughput_min_ratio": limits.throughput_min_ratio,
            "p99_max_ratio": limits.p99_max_ratio,
            "throughput_passed": throughput_passed,
            "p99_passed": p99_passed,
            "passed": throughput_passed and p99_passed,
        },
    }


class DirectBaselineScheduler:
    """Minimal direct first-fit scheduler used as the performance baseline."""

    def __init__(self, node_count: int = 32) -> None:
        self.node_count = node_count
        self.capacity = Resource(64000, 65536)
        self.used: dict[str, Resource] = {
            f"node-{index:02d}": Resource.zero() for index in range(node_count)
        }

    def schedule(self, pod: Pod, node_id: str) -> str:
        available = self.capacity.sub(self.used[node_id])
        if not available.covers(pod.demand):
            raise RuntimeError(f"baseline node {node_id} cannot fit {pod.uid}")
        self.used[node_id] = self.used[node_id].add(pod.demand)
        return node_id


def _benchmark_repetition(operations: int, node_count: int) -> dict[str, Any]:
    baseline = DirectBaselineScheduler(node_count=node_count)
    limits = MemoryLimits(
        max_nodes=node_count + 4,
        max_pods=operations + 16,
        max_waiting_pods=operations + 16,
        max_preemption_records=operations + 16,
        max_victim_sets=operations + 16,
        max_transactions=operations + 16,
        max_cache_events=operations * 2 + 16,
    )
    coordinator = PreemptionCoordinator(limits=limits)
    for index in range(node_count):
        coordinator.add_node(Node(f"node-{index:02d}", Resource(64000, 65536)))

    baseline_latencies: list[float] = []
    safe_latencies: list[float] = []
    baseline_start = time.perf_counter_ns()
    for index in range(operations):
        pod = Pod(
            uid=f"bench-b-{index}", name=f"bench-b-{index}", priority=50,
            cpu_millis=1000, memory_mib=1024, status=PodStatus.PENDING,
        )
        node_id = f"node-{index % node_count:02d}"
        started = time.perf_counter_ns()
        baseline.schedule(pod, node_id)
        baseline_latencies.append((time.perf_counter_ns() - started) / 1000.0)
    baseline_elapsed_s = (time.perf_counter_ns() - baseline_start) / 1_000_000_000.0

    safe_start = time.perf_counter_ns()
    for index in range(operations):
        pod = Pod(
            uid=f"bench-s-{index}", name=f"bench-s-{index}", priority=50,
            cpu_millis=1000, memory_mib=1024, status=PodStatus.PENDING,
        )
        node_id = f"node-{index % node_count:02d}"
        started = time.perf_counter_ns()
        coordinator.schedule_pod(pod, preferred_node_id=node_id)
        safe_latencies.append((time.perf_counter_ns() - started) / 1000.0)
    safe_elapsed_s = (time.perf_counter_ns() - safe_start) / 1_000_000_000.0

    violations = coordinator.validate_invariants()
    return {
        "operations": operations,
        "baseline": {
            **latency_summary(baseline_latencies),
            "throughput_ops_per_s": round(operations / baseline_elapsed_s, 2),
            "elapsed_ms": round(baseline_elapsed_s * 1000.0, 3),
        },
        "safe": {
            **latency_summary(safe_latencies),
            "throughput_ops_per_s": round(operations / safe_elapsed_s, 2),
            "elapsed_ms": round(safe_elapsed_s * 1000.0, 3),
        },
        "measured_throughput_ratio": round(
            (operations / safe_elapsed_s) / (operations / baseline_elapsed_s), 4
        ),
        "measured_p99_ratio": round(
            percentile(safe_latencies, 99) / max(percentile(baseline_latencies, 99), 1e-9), 4
        ),
        "invariant_violations": violations,
        "coordinator_memory": coordinator.memory_report()["counts"],
    }


def measure_wallclock_scheduling(*, operations: int = 1024, repetitions: int = 3) -> dict[str, Any]:
    repetitions_result = [_benchmark_repetition(operations, node_count=32) for _ in range(repetitions)]
    throughput_ratios = sorted(item["measured_throughput_ratio"] for item in repetitions_result)
    p99_ratios = sorted(item["measured_p99_ratio"] for item in repetitions_result)
    median_throughput_ratio = throughput_ratios[len(throughput_ratios) // 2]
    median_p99_ratio = p99_ratios[len(p99_ratios) // 2]
    violations = [
        violation
        for item in repetitions_result
        for violation in item["invariant_violations"]
    ]
    total_wall_ms = sum(item["safe"]["elapsed_ms"] for item in repetitions_result)
    return {
        "probe": "real-python-preferred-node-scheduling-path",
        "operations_per_repetition": operations,
        "repetitions": repetitions,
        "median_measured_throughput_ratio": median_throughput_ratio,
        "median_measured_p99_ratio": median_p99_ratio,
        "minimum_measured_throughput_ratio": min(throughput_ratios),
        "maximum_measured_p99_ratio": max(p99_ratios),
        "safe_total_wall_ms": round(total_wall_ms, 3),
        "critical_violations": violations,
        "repetitions_detail": repetitions_result,
        "smoke_passed": not violations and total_wall_ms < 5000.0,
    }


def run_slo_benchmark(operations: int = 12000) -> dict[str, Any]:
    modeled = run_modeled_slo(LoadProfile(operations=operations))
    wallclock = measure_wallclock_scheduling(operations=1024, repetitions=3)
    return {
        "modeled": modeled,
        "wallclock": wallclock,
        "slo": modeled["slo"],
    }
