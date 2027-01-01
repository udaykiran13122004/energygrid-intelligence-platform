#!/usr/bin/env bash

set -euo pipefail
umask 077

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PYTHON="${1:?Dashboard Python interpreter required}"
REPORT_DIR="$ROOT/test-results/dashboard"

test -x "$PYTHON"

export PYTHONNOUSERSITE=1
export PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$ROOT"
export COVERAGE_FILE="$REPORT_DIR/.coverage"

mkdir -p "$REPORT_DIR"

echo "===== VERIFY PYTHON VERSION ====="

"$PYTHON" - <<'PY'
import sys

if sys.version_info[:3] != (3, 14, 4):
    raise RuntimeError("Unexpected dashboard Python version")

print("PASS: Python 3.14.4")
PY

echo "===== VERIFY DEPENDENCY CONSISTENCY ====="

"$PYTHON" -m pip check

echo "===== RUN DASHBOARD TESTS ====="

"$PYTHON" -m coverage run \
    --rcfile=infra/dashboard/.coveragerc \
    -m unittest discover \
    -s tests/dashboard \
    -p "test_*.py" -v \
    2>&1 | tee "$REPORT_DIR/dashboard-tests.log"

echo "===== VERIFY TEST EXECUTION ====="

"$PYTHON" - "$REPORT_DIR/dashboard-tests.log" <<'PY'
import re
import sys
from pathlib import Path

report = Path(sys.argv[1]).read_text(encoding="utf-8")

matches = re.findall(r"(?m)^Ran (\d+) tests? in ", report)

if len(matches) != 1 or int(matches[0]) < 47:
    raise RuntimeError("Dashboard test inventory regression")

if not re.search(r"(?m)^OK$", report):
    raise RuntimeError("Dashboard tests did not complete cleanly")

print("PASS: Dashboard test inventory and results verified")
PY

echo "===== GENERATE COVERAGE REPORTS ====="

"$PYTHON" -m coverage report \
    --rcfile=infra/dashboard/.coveragerc \
    | tee "$REPORT_DIR/coverage.txt"

"$PYTHON" -m coverage json \
    --rcfile=infra/dashboard/.coveragerc \
    -o "$REPORT_DIR/coverage.json"

"$PYTHON" -m coverage xml \
    --rcfile=infra/dashboard/.coveragerc \
    -o "$REPORT_DIR/coverage.xml"

"$PYTHON" -m coverage html \
    --rcfile=infra/dashboard/.coveragerc \
    -d "$REPORT_DIR/htmlcov"

echo "===== ENFORCE COVERAGE THRESHOLDS ====="

"$PYTHON" scripts/check_coverage.py \
    --mode dashboard \
    --report "$REPORT_DIR/coverage.json"

echo "===== RUN UNFILTERED SECURITY AUDIT ====="

AUDIT_REPORT="$REPORT_DIR/security-audit.json"

rm -f "$AUDIT_REPORT"

AUDIT_EXIT_CODE=0

env -u VIRTUAL_ENV \
    PIPAPI_PYTHON_LOCATION="$PYTHON" \
    "$PYTHON" -m pip_audit \
    --local \
    --strict \
    --progress-spinner off \
    --timeout 30 \
    --format json \
    --output "$AUDIT_REPORT" \
    || AUDIT_EXIT_CODE=$?

test "$AUDIT_EXIT_CODE" -le 1
test -s "$AUDIT_REPORT"

echo "===== VERIFY AUDIT EXIT STATUS ====="

"$PYTHON" - "$AUDIT_REPORT" "$AUDIT_EXIT_CODE" <<'PY'
import json
import sys
from pathlib import Path

report = json.loads(
    Path(sys.argv[1]).read_text(encoding="utf-8")
)

exit_code = int(sys.argv[2])

findings = sum(
    len(dependency["vulns"])
    for dependency in report["dependencies"]
)

if exit_code != int(findings > 0):
    raise RuntimeError("Audit exit status and report disagree")

print("PASS: Audit exit status matches vulnerability inventory")
PY

echo "===== RECONCILE AUDIT INVENTORY ====="

"$PYTHON" scripts/check_dashboard_inventory.py \
    --report "$AUDIT_REPORT" \
    | tee "$REPORT_DIR/inventory-validation.txt"

echo "===== ENFORCE SECURITY POLICY ====="

"$PYTHON" scripts/check_dashboard_security.py \
    --report "$AUDIT_REPORT" \
    --scope ci \
    | tee "$REPORT_DIR/security-policy.txt"

echo "PASS: Dashboard CI validation completed"
