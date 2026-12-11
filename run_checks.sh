#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m compileall -q kubernetes_priority_preemption_validator tests
python3 -m unittest discover -s tests -p 'test_*.py' -v
python3 -m kubernetes_priority_preemption_validator acceptance \
  --strict \
  --output artifacts/kubernetes-priority-preemption-report.json
