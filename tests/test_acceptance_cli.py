import json
import tempfile
import unittest
from pathlib import Path

from kubernetes_priority_preemption_validator.acceptance import run_acceptance
from kubernetes_priority_preemption_validator.cli import main


class AcceptanceCliTest(unittest.TestCase):
    def test_quick_acceptance_report(self) -> None:
        report = run_acceptance(output_path=None, quick=True)
        self.assertTrue(report["ok"], msg=[c for c in report["checks"] if not c["passed"]])
        self.assertGreaterEqual(report["total_checks"], 40)
        self.assertEqual(report["passed_checks"], report["total_checks"])

    def test_cli_writes_json_and_returns_zero(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "report.json"
            exit_code = main(["acceptance", "--quick", "--output", str(output)])
            self.assertEqual(exit_code, 0)
            payload = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(payload["ok"])
            self.assertGreater(payload["total_checks"], 0)


if __name__ == "__main__":
    unittest.main()
