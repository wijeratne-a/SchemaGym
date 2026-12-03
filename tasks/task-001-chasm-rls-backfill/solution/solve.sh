#!/bin/bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
cp "$ROOT/semantic.yaml" /app/semantic.yaml
cp "$ROOT/oracle_etl.py" /app/pipelines/run_etl.py
chmod 755 /app/pipelines/run_etl.py
python3 /app/pipelines/run_etl.py \
  --db /app/warehouse.duckdb \
  --input /app/raw_events/incremental_batch.parquet
