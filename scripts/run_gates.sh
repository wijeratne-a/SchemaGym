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
if ! command -v harbor >/dev/null 2>&1; then
  echo "harbor CLI is not installed"
  exit 1
fi
if ! docker info >/dev/null 2>&1; then
  echo "the current user cannot talk to the Docker daemon"
  exit 1
fi
harbor lint tasks/task-001-chasm-rls-backfill
rm -rf /tmp/harbor-jobs/task001-nop /tmp/harbor-jobs/task001-oracle
harbor run -p tasks/task-001-chasm-rls-backfill -a nop -y -n 1 \
  -o /tmp/harbor-jobs --job-name task001-nop
python3 scripts/assert_harbor_reward.py /tmp/harbor-jobs/task001-nop 0.0
harbor run -p tasks/task-001-chasm-rls-backfill -a oracle -y -n 1 \
  -o /tmp/harbor-jobs --job-name task001-oracle
python3 scripts/assert_harbor_reward.py /tmp/harbor-jobs/task001-oracle 1.0
echo "ALL GATES PASSED"
