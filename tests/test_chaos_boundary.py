import unittest

from kubernetes_priority_preemption_validator.boundary import run_boundary_checks
from kubernetes_priority_preemption_validator.chaos import run_chaos_suite


class ChaosBoundaryTest(unittest.TestCase):
    def test_four_deterministic_chaos_seeds_pass(self) -> None:
        result = run_chaos_suite(case_count=4, steps=24)
        self.assertTrue(result["ok"], msg=[r["unexpected"] for r in result["results"] if not r["ok"]])

    def test_boundary_checks_pass(self) -> None:
        result = run_boundary_checks()
        self.assertTrue(result["passed"], msg=[c["detail"] for c in result["checks"] if not c["passed"]])


if __name__ == "__main__":
    unittest.main()
