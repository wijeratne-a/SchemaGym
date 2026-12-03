# warehouse-chaos-gym

A Meridian Commerce warehouse task. The analyst image starts with a damaged DuckDB file, a semantic model that fans out multi-fact totals and leaks rep access across a shared territory, and a loader that appends events. The grading image is separate: it sees only `warehouse.duckdb`, `semantic.yaml`, and `pipelines/run_etl.py`.

## Layout

- `src/sem_engine/sem_engine.py` is the canonical engine.
- `scripts/sync_engine.py` copies it into the analyst image and the grading image and checks the bytes match.
- `tasks/task-001-chasm-rls-backfill/` is the task (`schema_version = "1.4"`, separate grading image).

The GitHub source for this suite is [SchemaGym](https://github.com/wijeratne-a/SchemaGym).

## Run the gates

```bash
python3 -m pip install \
  duckdb==1.2.1 pyyaml==6.0.2 sqlglot==26.12.1 pytest==8.3.5 \
  numpy==2.2.3 pandas==2.2.3 pyarrow==19.0.1 'harbor==0.27.0'
bash scripts/run_gates.sh
```

Docker Engine and Docker Compose v2 are required, and the current user must be able to talk to the daemon. GitHub Actions runs the same script on every push and pull request.

The gates are:

1. Sync the engine and run `pytest tests_dev/test_sem_engine.py`.
2. Build `task001-agent` and `task001-verifier`. The analyst image must not keep a file whose name contains `corrupt` or `golden`.
3. Grade the untouched analyst files (`0.0`) and the reference repair (`1.0`).
4. Grade the staging-table loader in `tests_dev/alt_solution` (`1.0`).
5. Grade six mutations of the reference handoff (each `0.0`).
6. `harbor lint`, then Harbor `nop` (`0.0`) and `oracle` (`1.0`).
