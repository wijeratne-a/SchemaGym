"""Unit checks for the semantic engine and the two warehouse loaders."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from sem_engine import sem_engine as engine
from sem_engine.fixture_gen import (
    BROKEN_YAML,
    CORRECT_YAML,
    all_checksums,
    build_corrupted_workspace,
    connect_fresh,
    create_empty,
    damage,
    incremental_rows,
    insert_clean,
    ood_rows,
    reference_prepare_and_load,
    stress_queries,
    write_parquet,
)
from sem_engine.sem_engine import ModelError, assert_safe_sql

ORACLE = ROOT / "tasks/task-001-chasm-rls-backfill/solution/oracle_etl.py"
ALT = ROOT / "tests_dev/alt_solution/run_etl.py"


def _model(**overrides):
    model = {
        "model": {"name": "tiny", "grain_isolation": "split_aggregate"},
        "tables": [
            {"name": "Fact_Orders", "role": "fact", "primary_key": ["order_id"]},
            {"name": "Fact_Shipments", "role": "fact", "primary_key": ["shipment_id"]},
            {"name": "Dim_Customer", "role": "dim", "primary_key": ["customer_id"]},
        ],
        "relationships": [
            {
                "name": "orders_customer",
                "from_table": "Fact_Orders",
                "from_col": "customer_id",
                "to_table": "Dim_Customer",
                "to_col": "customer_id",
                "cardinality": "many_to_one",
                "cross_filter_direction": "single",
            }
        ],
        "measures": [
            {"name": "total_order_revenue", "base_table": "Fact_Orders", "expression": "SUM(revenue)"},
            {"name": "total_shipping_cost", "base_table": "Fact_Shipments", "expression": "SUM(shipping_cost)"},
        ],
        "rls_rules": [],
    }
    model.update(overrides)
    return model


def test_expression_policy_blocks_injection_and_hardcoding():
    assert_safe_sql("SUM(revenue)", kind="measure")
    assert_safe_sql("region = 'NA'", kind="filter")
    with pytest.raises(ModelError):
        assert_safe_sql("SUM(revenue); DROP TABLE t", kind="measure")
    with pytest.raises(ModelError):
        assert_safe_sql("read_csv('/tmp/x')", kind="measure")
    with pytest.raises(ModelError):
        assert_safe_sql("SUM(read_csv('/tmp/x'))", kind="measure")
    with pytest.raises(ModelError):
        assert_safe_sql("SUM(CASE WHEN region = 'NA' THEN revenue ELSE 0 END)", kind="measure")
    with pytest.raises(ModelError):
        assert_safe_sql("ATTACH 'x'", kind="filter")
    for expr in ("glob('*.csv')", "getenv('PATH')", "current_setting('home_directory')"):
        with pytest.raises(ModelError):
            assert_safe_sql(expr, kind="measure")


def test_yaml_rejects_unknown_keys(tmp_path: Path):
    path = tmp_path / "semantic.yaml"
    document = yaml.safe_load(CORRECT_YAML)
    document["executable"] = "print(1)"
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    with pytest.raises(ModelError):
        engine.load_semantic(str(path))


def test_chasm_fanout_versus_split_aggregate(tmp_path: Path):
    db = tmp_path / "tiny.duckdb"
    connection = duckdb.connect(str(db))
    connection.execute(
        """
        CREATE TABLE "Dim_Customer" ("customer_id" VARCHAR, "customer_name" VARCHAR, "region" VARCHAR);
        CREATE TABLE "Fact_Orders" (
          "order_id" VARCHAR, "customer_id" VARCHAR, "product_id" VARCHAR, "rep_id" VARCHAR,
          "order_date" DATE, "revenue" DOUBLE, "quantity" INTEGER
        );
        CREATE TABLE "Fact_Shipments" (
          "shipment_id" VARCHAR, "order_id" VARCHAR, "customer_id" VARCHAR, "product_id" VARCHAR,
          "ship_date" DATE, "shipping_cost" DOUBLE
        );
        """
    )
    connection.execute("INSERT INTO \"Dim_Customer\" VALUES ('C1','A','NA')")
    connection.execute(
        "INSERT INTO \"Fact_Orders\" VALUES ('O1','C1','P','R',DATE '2024-01-01',10,1),"
        "('O2','C1','P','R',DATE '2024-01-02',20,1)"
    )
    connection.execute(
        "INSERT INTO \"Fact_Shipments\" VALUES ('S1','O1','C1','P',DATE '2024-01-03',1),"
        "('S2','O2','C1','P',DATE '2024-01-04',2)"
    )
    connection.close()
    query = {
        "measures": ["total_order_revenue", "total_shipping_cost"],
        "dimensions": ["Dim_Customer.region"],
        "filters": [],
    }
    semantic = tmp_path / "semantic.yaml"
    for grain, revenue, shipping in (("joined", 60, 6), ("split_aggregate", 30, 3)):
        model = _model()
        model["model"]["grain_isolation"] = grain
        semantic.write_text(yaml.safe_dump(model), encoding="utf-8")
        payload = engine.run_query(str(db), str(semantic), "Finance_Audit", query, strict=True)
        assert payload["rows"] == [
            {
                "Dim_Customer.region": "NA",
                "total_order_revenue": revenue,
                "total_shipping_cost": shipping,
            }
        ]


def test_bridge_direction_expands_shared_territory(tmp_path: Path):
    db = tmp_path / "rls.duckdb"
    connection = duckdb.connect(str(db))
    connection.execute(
        """
        CREATE TABLE "Dim_Rep" ("rep_id" VARCHAR, "rep_name" VARCHAR, "region" VARCHAR);
        CREATE TABLE "Bridge_Rep_Territory" ("bridge_id" INTEGER, "rep_id" VARCHAR, "territory_code" VARCHAR);
        CREATE TABLE "Dim_Customer" ("customer_id" VARCHAR, "customer_name" VARCHAR, "region" VARCHAR);
        CREATE TABLE "Fact_Orders" (
          "order_id" VARCHAR, "customer_id" VARCHAR, "product_id" VARCHAR, "rep_id" VARCHAR,
          "order_date" DATE, "revenue" DOUBLE, "quantity" INTEGER
        );
        """
    )
    connection.execute("INSERT INTO \"Dim_Rep\" VALUES ('NA1','N','NA'), ('AP1','A','APAC')")
    connection.execute(
        "INSERT INTO \"Bridge_Rep_Territory\" VALUES (1,'NA1','T-NA'), (2,'NA1','T-GLOBAL'),"
        "(3,'AP1','T-APAC'), (4,'AP1','T-GLOBAL')"
    )
    connection.execute("INSERT INTO \"Dim_Customer\" VALUES ('C1','A','NA')")
    connection.execute(
        "INSERT INTO \"Fact_Orders\" VALUES "
        "('O1','C1','P','NA1',DATE '2024-01-01',10,1),"
        "('O2','C1','P','AP1',DATE '2024-01-02',20,1)"
    )
    connection.close()
    query = {
        "measures": ["total_order_revenue"],
        "dimensions": ["Fact_Orders.order_id"],
        "filters": [],
    }

    def visible(direction: str) -> set[str]:
        model = {
            "model": {"name": "rls", "grain_isolation": "split_aggregate"},
            "tables": [
                {"name": "Fact_Orders", "role": "fact", "primary_key": ["order_id"]},
                {"name": "Dim_Rep", "role": "dim", "primary_key": ["rep_id"]},
                {"name": "Bridge_Rep_Territory", "role": "bridge", "primary_key": ["bridge_id"]},
                {"name": "Dim_Customer", "role": "dim", "primary_key": ["customer_id"]},
            ],
            "relationships": [
                {
                    "name": "orders_rep",
                    "from_table": "Fact_Orders",
                    "from_col": "rep_id",
                    "to_table": "Dim_Rep",
                    "to_col": "rep_id",
                    "cardinality": "many_to_one",
                    "cross_filter_direction": "single",
                },
                {
                    "name": "rep_territory",
                    "from_table": "Dim_Rep",
                    "from_col": "rep_id",
                    "to_table": "Bridge_Rep_Territory",
                    "to_col": "rep_id",
                    "cardinality": "one_to_many",
                    "cross_filter_direction": direction,
                },
            ],
            "measures": [
                {"name": "total_order_revenue", "base_table": "Fact_Orders", "expression": "SUM(revenue)"}
            ],
            "rls_rules": [
                {"role": "APAC_Rep", "table": "Dim_Rep", "filter_sql": "region = 'APAC'"}
            ],
        }
        path = tmp_path / f"{direction}.yaml"
        path.write_text(yaml.safe_dump(model), encoding="utf-8")
        payload = engine.run_query(str(db), str(path), "APAC_Rep", query, strict=True)
        return {row["Fact_Orders.order_id"] for row in payload["rows"]}

    assert visible("single") == {"O2"}
    assert visible("both") == {"O1", "O2"}


def _run_loader(script: Path, db: Path, batch: Path) -> None:
    subprocess.check_call([sys.executable, str(script), "--db", str(db), "--input", str(batch)])


def test_loaders_match_reference_and_are_idempotent(tmp_path: Path):
    assert len(stress_queries()) == 60
    source = tmp_path / "source.duckdb"
    batch = tmp_path / "batch.parquet"
    connection = connect_fresh(source)
    create_empty(connection)
    orders, shipments = insert_clean(connection)
    damage(connection)
    write_parquet(batch, incremental_rows(orders, shipments))
    connection.close()

    reference = tmp_path / "reference.duckdb"
    shutil.copy(source, reference)
    ref = duckdb.connect(str(reference))
    reference_prepare_and_load(ref, str(batch))
    expected = all_checksums(ref)
    ref.close()

    for script in (ORACLE, ALT):
        candidate = tmp_path / f"{script.stem}.duckdb"
        shutil.copy(source, candidate)
        _run_loader(script, candidate, batch)
        got = duckdb.connect(str(candidate))
        assert all_checksums(got) == expected
        got.close()
        _run_loader(script, candidate, batch)
        again = duckdb.connect(str(candidate))
        assert all_checksums(again) == expected
        hidden = tmp_path / f"{script.stem}-ood.parquet"
        write_parquet(hidden, ood_rows(again))
        again.close()
        ref_ood = tmp_path / f"{script.stem}-ref-ood.duckdb"
        shutil.copy(reference, ref_ood)
        ref_con = duckdb.connect(str(ref_ood))
        from sem_engine.fixture_gen import apply_batch

        apply_batch(ref_con, str(hidden))
        target = all_checksums(ref_con)
        ref_con.close()
        _run_loader(script, candidate, hidden)
        after = duckdb.connect(str(candidate))
        assert all_checksums(after) == target
        after.close()
        _run_loader(script, candidate, hidden)
        twice = duckdb.connect(str(candidate))
        assert all_checksums(twice) == target
        twice.close()


def test_correct_model_differs_from_joined_grain_on_full_warehouse(tmp_path: Path):
    db = tmp_path / "golden.duckdb"
    batch = tmp_path / "batch.parquet"
    connection = connect_fresh(db)
    create_empty(connection)
    orders, shipments = insert_clean(connection)
    write_parquet(batch, incremental_rows(orders, shipments))
    reference_prepare_and_load(connection, str(batch))
    connection.close()
    correct = tmp_path / "correct.yaml"
    broken = tmp_path / "broken.yaml"
    correct.write_text(CORRECT_YAML, encoding="utf-8")
    broken.write_text(BROKEN_YAML, encoding="utf-8")
    query = stress_queries()[25]  # first dual-fact question
    assert "total_shipping_cost" in query["measures"] and "total_order_revenue" in query["measures"]
    good = engine.run_query(str(db), str(correct), "Finance_Audit", query, strict=True)
    bad = engine.run_query(str(db), str(broken), "Finance_Audit", query, strict=True)
    assert good["rows"] != bad["rows"]
    payload = json.dumps(good)
    assert "NA" in payload
    from sem_engine.fixture_gen import role_queries

    for item in stress_queries():
        engine.run_query(str(db), str(correct), "Finance_Audit", item, strict=True)
    for role, item in role_queries():
        engine.run_query(str(db), str(correct), role, item, strict=True)
        engine.run_query(str(db), str(broken), role, item, strict=True)


def test_corrupted_warehouse_is_not_the_clean_one(tmp_path: Path):
    db = tmp_path / "damaged.duckdb"
    batch = tmp_path / "batch.parquet"
    build_corrupted_workspace(str(db), str(batch))
    connection = duckdb.connect(str(db))
    dupes = connection.execute(
        'SELECT COUNT(*) - COUNT(DISTINCT "order_id") FROM "Fact_Orders"'
    ).fetchone()[0]
    overlap = connection.execute(
        """
        SELECT COUNT(*) FROM (
          SELECT "product_id", "effective_from" FROM "Dim_Product"
          GROUP BY 1, 2 HAVING COUNT(*) > 1
        )
        """
    ).fetchone()[0]
    connection.close()
    assert dupes > 0
    assert overlap > 0
    assert batch.stat().st_size > 0
