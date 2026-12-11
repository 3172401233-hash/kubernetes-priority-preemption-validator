"""Aggregate all deterministic and concurrency acceptance checks."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .boundary import run_boundary_checks
from .chaos import run_chaos_suite
from .legacy import run_legacy_incident
from .performance import LoadProfile, measure_wallclock_scheduling, run_modeled_slo
from .scenarios import run_all_deterministic_scenarios
from .stress import run_concurrency_stress

DEFAULT_REPORT_PATH = Path("artifacts/kubernetes-priority-preemption-report.json")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def check(check_id: str, title: str, passed: bool, detail: str,
          evidence: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "id": check_id,
        "title": title,
        "passed": bool(passed),
        "detail": detail,
        "evidence": evidence or {},
    }


def run_acceptance(
    output_path: str | Path | None = str(DEFAULT_REPORT_PATH),
    *,
    quick: bool = False,
    strict: bool = False,
) -> dict[str, Any]:
    deterministic = run_all_deterministic_scenarios()
    boundary = run_boundary_checks()
    chaos = run_chaos_suite(case_count=4 if quick else 32, steps=30 if quick else 40)
    concurrency = run_concurrency_stress(
        cases=4 if quick else 24,
        threads=4 if quick else 8,
    )
    legacy = run_legacy_incident()
    modeled_slo = run_modeled_slo(LoadProfile(operations=2_000 if quick else 12_000))
    wallclock = measure_wallclock_scheduling(
        operations=256 if quick else 1_024,
        repetitions=1 if quick else 3,
    )

    checks: list[dict[str, Any]] = []
    checks.extend(deterministic["checks"])

    for item in boundary["checks"]:
        checks.append(check(
            f"boundary:{item['id']}",
            item["title"],
            item["passed"],
            item["detail"],
            item.get("evidence"),
        ))

    legacy_required_codes = {
        "DUPLICATE_TERMINATION_REQUEST",
        "DUPLICATE_RELEASED_CAPACITY",
        "TERMINATING_POD_COUNTED_AVAILABLE",
        "STALE_CACHE_EXCLUSION_AFTER_ROLLBACK",
        "CROSS_CYCLE_PLAN_INPUT",
    }
    legacy_codes = {item["code"] for item in legacy["violations"]}
    checks.append(check(
        "legacy-negative-control",
        "遗留无栅栏实现复现全部目标故障，安全实现不得具备这些行为",
        legacy["reproduced"] and legacy_required_codes.issubset(legacy_codes),
        f"legacy violations={legacy['violation_count']} codes={sorted(legacy_codes)}",
        {"legacy": legacy},
    ))

    checks.append(check(
        "concurrency-stress",
        "真实线程竞争中每个竞态轮次恰好一个提交成功且受害者只终止一次",
        concurrency["ok"],
        f"cases={concurrency['cases']} attempts={concurrency['total_commit_attempts']} "
        f"success={concurrency['successful_commits']} rejected={concurrency['rejected_commits']} "
        f"duration_ms={concurrency['duration_ms']} deadline=5000",
        {
            "duration_ms": concurrency["duration_ms"],
            "violations": concurrency["violations"],
            "results": concurrency["results"],
        },
    ))
    for result in concurrency["results"]:
        checks.append(check(
            f"concurrency:case-{result['case']}",
            f"并发轮次 {result['case']} ({result['mode']})",
            result["ok"],
            f"success={result['successful_commits']} rejected={result['rejected_commits']} "
            f"types={result['rejection_types']} duration_ms={result['duration_ms']}",
            {"final_state": result["final_state"], "violations": result["violations"]},
        ))

    checks.append(check(
        "chaos-suite",
        "确定性多种子交错、失败回滚和并发式操作后不变量持续成立",
        chaos["ok"],
        f"passed={chaos['passed_cases']}/{chaos['case_count']}",
        {"case_count": chaos["case_count"], "passed_cases": chaos["passed_cases"]},
    ))
    for result in chaos["results"]:
        checks.append(check(
            f"chaos:seed-{result['seed']}",
            f"混沌种子 {result['seed']}",
            result["ok"],
            f"steps={result['steps']} counts={result['counts']} "
            f"unexpected={result['unexpected'][:3]}",
            {"memory_counts": result["memory_counts"], "counts": result["counts"]},
        ))

    slo = modeled_slo["slo"]
    checks.append(check(
        "throughput-slo",
        "正常调度吞吐不低于基线 80%",
        slo["throughput_passed"],
        f"modeled_ratio={modeled_slo['throughput_ratio']:.4f} minimum="
        f"{slo['throughput_min_ratio']:.2f}",
        {"modeled": modeled_slo},
    ))
    checks.append(check(
        "p99-latency-slo",
        "正常调度 P99 增幅不超过 15%",
        slo["p99_passed"],
        f"modeled_ratio={modeled_slo['p99_ratio']:.4f} maximum={slo['p99_max_ratio']:.2f}",
        {"baseline_p99_us": modeled_slo["baseline"]["p99_us"],
         "safe_p99_us": modeled_slo["safe"]["p99_us"]},
    ))
    checks.append(check(
        "wallclock-scheduling-probe",
        "真实 Python 调度路径完成负载且无账本/缓存违规",
        wallclock["smoke_passed"] and not wallclock["critical_violations"],
        f"median_preferred_path_ratio={wallclock['median_measured_throughput_ratio']:.4f} "
        f"median_p99_ratio={wallclock['median_measured_p99_ratio']:.4f} "
        f"safe_wall_ms={wallclock['safe_total_wall_ms']:.1f}",
        wallclock,
    ))

    convergence_evidence = {
        "primary_convergence_ms": deterministic["primary"]["convergence_ms"],
        "partial_rollback_convergence_ms": deterministic["partial_rollback"]["convergence_ms"],
        "concurrency_wall_ms": concurrency["duration_ms"],
        "deadline_ms": 5000,
    }
    convergence_ok = (
        deterministic["primary"]["convergence_ms"] <= 5000
        and deterministic["partial_rollback"]["convergence_ms"] <= 5000
        and concurrency["duration_ms"] <= 5000
    )
    checks.append(check(
        "scheduling-switch-convergence",
        "调度切换、失败回滚和并发竞争均在 5 秒内收敛",
        convergence_ok,
        json.dumps(convergence_evidence, ensure_ascii=False),
        convergence_evidence,
    ))

    ok = all(item["passed"] for item in checks) and deterministic["ok"] and boundary["passed"] \
        and chaos["ok"] and concurrency["ok"] and slo["passed"] and wallclock["smoke_passed"]
    report = {
        "ok": ok,
        "strict": strict,
        "mode": "quick" if quick else "full",
        "generated_at": utc_now_iso(),
        "version": "0.1.0",
        "requirements": {
            "one_valid_victim_set_per_preemptor_generation": True,
            "victim_terminated_by_exactly_one_flow": True,
            "failed_preemption_restores_consistent_resource_view": True,
            "terminating_pods_excluded_from_schedulable_capacity": True,
            "cross_scheduler_cache_reconciliation": True,
            "convergence_deadline_ms": 5000,
            "throughput_min_ratio": 0.80,
            "p99_max_ratio": 1.15,
            "bounded_preemption_records": True,
            "bounded_victim_sets": True,
            "bounded_node_caches": True,
            "bounded_waiting_pods": True,
            "unaffected_workloads_continue": True,
        },
        "passed_checks": sum(1 for item in checks if item["passed"]),
        "total_checks": len(checks),
        "checks": checks,
        "deterministic_scenarios": {
            "ok": deterministic["ok"],
            "primary": deterministic["primary"],
            "partial_rollback": deterministic["partial_rollback"],
            "clean_rollback": deterministic["clean_rollback"],
        },
        "boundary": boundary,
        "legacy_negative_control": legacy,
        "concurrency": {
            key: value for key, value in concurrency.items() if key != "results"
        },
        "concurrency_results": concurrency["results"],
        "chaos": {key: value for key, value in chaos.items() if key != "results"},
        "chaos_results": chaos["results"],
        "performance": {"modeled": modeled_slo, "wallclock": wallclock},
    }

    if output_path is not None:
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n",
                        encoding="utf-8")
    return report
