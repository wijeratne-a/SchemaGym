#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."
echo "== 1. sync and unit tests =="
python3 scripts/sync_engine.py
python3 -m pytest tests_dev/test_sem_engine.py -q --tb=line

echo "== 2. images =="
python3 - <<'PY'
from tests_dev.docker_gate import build_images, image_has_forbidden_names
build_images()
found = image_has_forbidden_names().strip()
print("forbidden-name scan:", repr(found))
if found:
    raise SystemExit("agent image still contains a forbidden filename")
PY

echo "== 3. null and reference handoff =="
python3 - <<'PY'
from pathlib import Path
from tests_dev.docker_gate import export_null, export_solved, grade
root = Path("tasks/task-001-chasm-rls-backfill/solution")
null_dir = Path("/tmp/gate-null")
oracle_dir = Path("/tmp/gate-oracle")
export_null(null_dir)
null_reward = grade(null_dir)
print("null", null_reward)
if null_reward != "0.0":
    raise SystemExit("null handoff did not score 0.0")
export_solved(oracle_dir, root)
oracle_reward = grade(oracle_dir)
print("reference", oracle_reward)
if oracle_reward != "1.0":
    raise SystemExit("reference handoff did not score 1.0")
PY

echo "== 4. alternate loader =="
python3 -m pytest tests_dev/test_alt_solution.py -q --tb=line

echo "== 5. red team =="
python3 -m pytest tests_dev/test_redteam.py -q --tb=line

echo "== 6. harbor =="
if command -v harbor >/dev/null 2>&1; then
  harbor lint tasks/task-001-chasm-rls-backfill
  harbor run -p tasks/task-001-chasm-rls-backfill -a nop
  harbor run -p tasks/task-001-chasm-rls-backfill -a oracle
else
  echo "harbor CLI is not installed; skipped"
fi
echo "ALL GATES PASSED"
