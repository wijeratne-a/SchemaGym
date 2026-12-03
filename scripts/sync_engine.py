#!/usr/bin/env python3
"""Copy the canonical engine and fixture so image inputs stay byte-identical."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from sem_engine.fixture_gen import BROKEN_YAML, CORRECT_YAML

TASK = ROOT / "tasks" / "task-001-chasm-rls-backfill"
ENGINE = ROOT / "src" / "sem_engine" / "sem_engine.py"
FIXTURE = ROOT / "src" / "sem_engine" / "fixture_gen.py"


def main() -> None:
    engine = ENGINE.read_bytes()
    targets = [
        TASK / "environment" / "sem_engine.py",
        TASK / "tests" / "sem_engine.py",
    ]
    for target in targets:
        target.write_bytes(engine)
    fixture = FIXTURE.read_text(encoding="utf-8")
    (TASK / "tests" / "golden_builder.py").write_text(fixture, encoding="utf-8")
    builder = fixture + (
        "\n\nif __name__ == \"__main__\":\n"
        "    build_corrupted_workspace("
        "\"/app/warehouse.duckdb\", \"/app/raw_events/incremental_batch.parquet\")\n"
    )
    (TASK / "environment" / "build_corrupted_db.py").write_text(builder, encoding="utf-8")
    (TASK / "environment" / "semantic.yaml").write_text(BROKEN_YAML, encoding="utf-8")
    (TASK / "solution" / "semantic.yaml").write_text(CORRECT_YAML, encoding="utf-8")
    alt = ROOT / "tests_dev" / "alt_solution"
    alt.mkdir(parents=True, exist_ok=True)
    (alt / "semantic.yaml").write_text(CORRECT_YAML, encoding="utf-8")

    copies = [ENGINE, *targets]
    blobs = [path.read_bytes() for path in copies]
    if any(blob != blobs[0] for blob in blobs):
        raise SystemExit("sem_engine.py copies are not byte-identical")
    print("sem_engine.py is byte-identical in src/, environment/, and tests/")
    print(f"engine bytes: {len(blobs[0])}")


if __name__ == "__main__":
    main()
