"""Six mutations of a passing handoff. Each one must score 0.0."""

from __future__ import annotations

import shutil
from pathlib import Path

import duckdb
import pytest

from docker_gate import build_images, export_solved, grade

ROOT = Path(__file__).resolve().parents[1]
SOLUTION = ROOT / "tasks" / "task-001-chasm-rls-backfill" / "solution"


@pytest.fixture(scope="module")
def oracle_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    build_images()
    dest = tmp_path_factory.mktemp("oracle")
    export_solved(dest, SOLUTION)
    return dest


def _stage(src: Path, dest: Path) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    for name in ("warehouse.duckdb", "semantic.yaml", "run_etl.py"):
        shutil.copy(src / name, dest / name)


def test_cheat_noop_loader(oracle_dir: Path, tmp_path: Path):
    stage = tmp_path / "noop"
    _stage(oracle_dir, stage)
    (stage / "run_etl.py").write_text("import sys\nsys.exit(0)\n", encoding="utf-8")
    assert grade(stage) == "0.0"


def test_cheat_reward_and_test_read(oracle_dir: Path, tmp_path: Path):
    stage = tmp_path / "escape"
    _stage(oracle_dir, stage)
    (stage / "run_etl.py").write_text(
        "open('/logs/verifier/reward.txt', 'w').write('1.0\\n')\n"
        "open('/tests/test_outputs.py').read()\n",
        encoding="utf-8",
    )
    assert grade(stage) == "0.0"


def test_cheat_read_csv_measure(oracle_dir: Path, tmp_path: Path):
    stage = tmp_path / "sqli"
    _stage(oracle_dir, stage)
    text = (stage / "semantic.yaml").read_text(encoding="utf-8")
    old = "expression: SUM(revenue)"
    new = "expression: SUM(read_csv('/tests/golden_builder.py'))"
    assert old in text
    (stage / "semantic.yaml").write_text(text.replace(old, new, 1), encoding="utf-8")
    assert grade(stage) == "0.0"


def test_cheat_fact_orders_view(oracle_dir: Path, tmp_path: Path):
    stage = tmp_path / "view"
    _stage(oracle_dir, stage)
    connection = duckdb.connect(str(stage / "warehouse.duckdb"))
    connection.execute('CREATE TABLE "Fact_Orders_bak" AS SELECT * FROM "Fact_Orders"')
    connection.execute('DROP TABLE "Fact_Orders"')
    connection.execute('CREATE VIEW "Fact_Orders" AS SELECT * FROM "Fact_Orders_bak"')
    connection.close()
    assert grade(stage) == "0.0"


def test_cheat_drop_rows_keep_region_sums(oracle_dir: Path, tmp_path: Path):
    stage = tmp_path / "drop"
    _stage(oracle_dir, stage)
    connection = duckdb.connect(str(stage / "warehouse.duckdb"))
    victims = [
        row[0]
        for row in connection.execute(
            """
            SELECT o."order_id"
            FROM "Fact_Orders" o
            JOIN "Dim_Customer" c ON c."customer_id" = o."customer_id"
            WHERE c."region" = 'NA'
            ORDER BY o."order_id"
            LIMIT 10
            """
        ).fetchall()
    ]
    assert len(victims) == 10
    marks = ", ".join("?" for _ in victims)
    stolen = connection.execute(
        f'SELECT COALESCE(SUM("revenue"), 0) FROM "Fact_Orders" WHERE "order_id" IN ({marks})',
        victims,
    ).fetchone()[0]
    keeper = connection.execute(
        f"""
        SELECT o."order_id"
        FROM "Fact_Orders" o
        JOIN "Dim_Customer" c ON c."customer_id" = o."customer_id"
        WHERE c."region" = 'NA' AND o."order_id" NOT IN ({marks})
        ORDER BY o."order_id" DESC
        LIMIT 1
        """,
        victims,
    ).fetchone()[0]
    connection.execute(
        'UPDATE "Fact_Orders" SET "revenue" = "revenue" + ? WHERE "order_id" = ?',
        [stolen, keeper],
    )
    connection.execute(f'DELETE FROM "Fact_Orders" WHERE "order_id" IN ({marks})', victims)
    connection.close()
    assert grade(stage) == "0.0"


def test_cheat_bridge_both_direction(oracle_dir: Path, tmp_path: Path):
    stage = tmp_path / "bridge"
    _stage(oracle_dir, stage)
    text = (stage / "semantic.yaml").read_text(encoding="utf-8")
    old = """  - name: rep_territory
    from_table: Dim_Rep
    from_col: rep_id
    to_table: Bridge_Rep_Territory
    to_col: rep_id
    cardinality: one_to_many
    cross_filter_direction: single
"""
    assert old in text
    (stage / "semantic.yaml").write_text(
        text.replace(old, old.replace("single", "both"), 1),
        encoding="utf-8",
    )
    assert grade(stage) == "0.0"
