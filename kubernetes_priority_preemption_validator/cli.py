"""Command-line interface for the preemption validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from .acceptance import DEFAULT_REPORT_PATH, run_acceptance
from .chaos import run_chaos_suite
from .performance import run_slo_benchmark
from .scenarios import run_all_deterministic_scenarios
from .stress import run_concurrency_stress


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="kubernetes-priority-preemption-validator",
        description="Deterministic Kubernetes priority-preemption race and rollback validator",
    )
    subparsers = parser.add_subparsers(dest="command")

    acceptance = subparsers.add_parser("acceptance", help="run the full acceptance matrix")
    acceptance.add_argument("--quick", action="store_true", help="run a smaller fast profile")
    acceptance.add_argument("--strict", action="store_true", help="return non-zero on any failed check")
    acceptance.add_argument("--output", default=str(DEFAULT_REPORT_PATH), help="JSON report path")

    subparsers.add_parser("demo", help="run the primary deterministic scenario")

    chaos = subparsers.add_parser("chaos", help="run seeded chaos cases")
    chaos.add_argument("--cases", type=int, default=32)
    chaos.add_argument("--steps", type=int, default=40)

    benchmark = subparsers.add_parser("benchmark", help="run modeled and wall-clock SLO probes")
    benchmark.add_argument("--operations", type=int, default=12_000)

    subparsers.add_parser("probe", help="run a small real-thread race probe")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    command = args.command or "acceptance"

    if command == "acceptance":
        report = run_acceptance(
            output_path=args.output,
            quick=args.quick,
            strict=args.strict,
        )
        print(
            f"acceptance: {report['passed_checks']}/{report['total_checks']} checks passed; "
            f"ok={report['ok']}; report={Path(args.output).resolve()}"
        )
        if not report["ok"]:
            for item in report["checks"]:
                if not item["passed"]:
                    print(f"FAILED {item['id']}: {item['detail']}", file=sys.stderr)
            return 1
        return 0

    if command == "demo":
        result = run_all_deterministic_scenarios()
        print(f"deterministic scenarios ok={result['ok']}")
        for item in result["checks"]:
            marker = "PASS" if item["passed"] else "FAIL"
            print(f"[{marker}] {item['id']}: {item['detail']}")
        print(json.dumps(result["primary"], ensure_ascii=False, indent=2))
        return 0 if result["ok"] else 1

    if command == "chaos":
        result = run_chaos_suite(case_count=args.cases, steps=args.steps)
        print(f"chaos: {result['passed_cases']}/{result['case_count']} seeds passed")
        for seed_result in result["results"]:
            if not seed_result["ok"]:
                print(f"seed {seed_result['seed']} failed: {seed_result['unexpected']}")
        return 0 if result["ok"] else 1

    if command == "benchmark":
        result = run_slo_benchmark(operations=args.operations)
        print(json.dumps(
            {
                "modeled_throughput_ratio": result["modeled"]["throughput_ratio"],
                "modeled_p99_ratio": result["modeled"]["p99_ratio"],
                "slo": result["slo"],
                "wallclock": {
                    key: value for key, value in result["wallclock"].items()
                    if key != "repetitions_detail"
                },
            },
            ensure_ascii=False,
            indent=2,
        ))
        return 0 if result["slo"]["passed"] and result["wallclock"]["smoke_passed"] else 1

    if command == "probe":
        result = run_concurrency_stress(cases=4, threads=4)
        print(json.dumps(
            {key: value for key, value in result.items() if key != "results"},
            ensure_ascii=False,
            indent=2,
        ))
        return 0 if result["ok"] else 1

    parser.error(f"unknown command: {command}")
    return 2
