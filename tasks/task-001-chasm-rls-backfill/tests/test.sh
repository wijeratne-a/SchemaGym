#!/bin/bash
set -uo pipefail
mkdir -p /logs/verifier /tests/fixtures
rm -f /logs/verifier/reward.txt /logs/verifier/reward.json
chown root:root /tests /logs/verifier
chmod 700 /tests /logs/verifier
cd /tests
python3 -m pytest /tests/test_outputs.py -q --tb=line > /logs/verifier/pytest.txt 2>&1
code=$?
if [ "$code" -eq 0 ]; then
  printf '1.0\n' > /logs/verifier/reward.txt
else
  printf '0.0\n' > /logs/verifier/reward.txt
fi
exit 0
