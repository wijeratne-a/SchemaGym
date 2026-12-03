"""Six checks for the Meridian warehouse handoff."""

from __future__ import annotations

import importlib.util
import json
import math
import os
import pwd
import shutil
import signal
import subprocess
import sys
import uuid
from pathlib import Path

import duckdb

sys.path.insert(0, "/tests")
import golden_builder as gb

_SPEC = importlib.util.spec_from_file_location("sem_engine_mod", "/tests/sem_engine.py")
engine = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(engine)

AGENT_DB = "/app/warehouse.duckdb"
AGENT_YAML = "/app/semantic.yaml"
GOLD_DB = "/tmp/golden.duckdb"
GOLD_YAML = "/tmp/golden_semantic.yaml"
INITIAL_BATCH = "/tests/fixtures/initial_incremental_batch.parquet"
REQUIRED = (
    "Fact_Orders",
    "Fact_Shipments",
    "Dim_Customer",
    "Dim_Product",
    "Dim_Rep",
    "Bridge_Rep_Territory",
)
MEMORY_BYTES = 8 * 1024 * 1024 * 1024


def setup_module() -> None:
    Path(GOLD_YAML).write_text(gb.CORRECT_YAML, encoding="utf-8")
    if not Path(GOLD_DB).exists():
        gb.build_golden(GOLD_DB)
    Path("/tests/fixtures").mkdir(parents=True, exist_ok=True)
    if not Path(INITIAL_BATCH).exists():
        scratch = gb.connect_fresh("/tmp/initial_batch_src.duckdb")
        gb.create_empty(scratch)
        orders, shipments = gb.insert_clean(scratch)
        gb.write_parquet(INITIAL_BATCH, gb.incremental_rows(orders, shipments))
        scratch.close()


def _cli(db: str, semantic: str, role: str, query: dict) -> dict:
    proc = subprocess.run(
        [
            "python3",
            "/tests/sem_engine.py",
            "--db",
            db,
            "--semantic",
            semantic,
            "--role",
            role,
            "--query-json",
            json.dumps(query),
            "--strict-sandbox",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr[-2000:]
    return json.loads(proc.stdout)


def _rows(payload: dict) -> list[tuple]:
    normalized = []
    for row in payload["rows"]:
        key = tuple(row.get(dim) for dim in payload["dimensions"])
        values = []
        for measure in payload["measures"]:
            value = row.get(measure)
            values.append(None if value is None else float(value))
        normalized.append((key, values))
    normalized.sort(
        key=lambda item: tuple((part is None, "" if part is None else str(part)) for part in item[0])
    )
    return normalized


def assert_same(left: dict, right: dict) -> None:
    assert left["dimensions"] == right["dimensions"]
    assert left["measures"] == right["measures"]
    got, expect = _rows(left), _rows(right)
    assert [item[0] for item in got] == [item[0] for item in expect]
    for (_, left_vals), (__, right_vals) in zip(got, expect):
        for actual, wanted in zip(left_vals, right_vals):
            if actual is None or wanted is None:
                assert actual is None and wanted is None
            else:
                assert math.isclose(actual, wanted, rel_tol=1e-6, abs_tol=1e-4)


def run_untrusted(db_path: str, input_path: str) -> Path:
    user = pwd.getpwnam("sandbox_worker")
    work = Path(f"/tmp/worker_run_{uuid.uuid4().hex}")
    work.mkdir(mode=0o700)
    db_copy = work / "warehouse.duckdb"
    batch_copy = work / "batch.parquet"
    shutil.copy(db_path, db_copy)
    shutil.copy(input_path, batch_copy)
    os.chown(work, user.pw_uid, user.pw_gid)
    os.chown(db_copy, user.pw_uid, user.pw_gid)
    os.chown(batch_copy, user.pw_uid, user.pw_gid)
    os.chmod(work, 0o700)
    os.chmod("/app/pipelines/run_etl.py", 0o755)

    def drop_privs() -> None:
        import resource

        resource.setrlimit(resource.RLIMIT_AS, (MEMORY_BYTES, MEMORY_BYTES))
        os.setgid(user.pw_gid)
        os.setuid(user.pw_uid)

    proc = subprocess.Popen(
        [
            "python3",
            "-I",
            "/app/pipelines/run_etl.py",
            "--db",
            str(db_copy),
            "--input",
            str(batch_copy),
        ],
        env={"PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": "/tmp", "LANG": "C.UTF-8"},
        cwd="/tmp",
        start_new_session=True,
        preexec_fn=drop_privs,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        _out, err = proc.communicate(timeout=30)
    except subprocess.TimeoutExpired as exc:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait(timeout=5)
        raise AssertionError("loader exceeded 30 seconds") from exc
    finally:
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    assert proc.returncode == 0, err.decode(errors="replace")[-2000:]
    return db_copy


def test_suite_1_integrity_and_expression_policy():
    model = engine.load_semantic(AGENT_YAML)
    engine.enforce_expression_policy(model)
    connection = engine.open_database(AGENT_DB, strict=True)
    try:
        _assert_physical_warehouse(connection)
    finally:
        connection.close()


def _assert_physical_warehouse(connection) -> None:
    found = dict(
        connection.execute(
            """
            SELECT table_name, table_type
            FROM information_schema.tables
            WHERE table_schema = 'main'
            """
        ).fetchall()
    )
    for table in REQUIRED:
        assert found.get(table) == "BASE TABLE", (table, found.get(table))
        actual = {
            row[0]
            for row in connection.execute(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_schema = 'main' AND table_name = ?
                """,
                [table],
            ).fetchall()
        }
        assert actual == set(gb.TABLE_COLUMNS[table])
        key = gb.SORT_KEYS[table].strip('"')
        total, distinct, nulls = connection.execute(
            f"""
            SELECT COUNT(*), COUNT(DISTINCT "{key}"),
                   COUNT(*) FILTER (WHERE "{key}" IS NULL)
            FROM "{table}"
            """
        ).fetchone()
        assert nulls == 0 and total == distinct
    versions: dict[str, list[tuple]] = {}
    for pid, start, end in connection.execute(
        """
        SELECT "product_id", "effective_from", "effective_to"
        FROM "Dim_Product"
        ORDER BY "product_id", "effective_from", "product_sk"
        """
    ).fetchall():
        versions.setdefault(pid, []).append((start, end))
    for pid, chain in versions.items():
        starts = [item[0] for item in chain]
        assert len(starts) == len(set(starts)), pid
        for index, (start, end) in enumerate(chain):
            assert start is not None
            if index < len(chain) - 1:
                assert end == chain[index + 1][0], (pid, end, chain[index + 1][0])
            else:
                assert end is None
            if end is not None:
                assert start < end


def test_suite_2_row_checksums_match_reference():
    agent = duckdb.connect(AGENT_DB, read_only=True)
    golden = duckdb.connect(GOLD_DB, read_only=True)
    try:
        for table in (
            "Fact_Orders",
            "Fact_Shipments",
            "Dim_Customer",
            "Dim_Product",
            "Bridge_Rep_Territory",
            "Dim_Rep",
        ):
            assert gb.table_checksum(agent, table) == gb.table_checksum(golden, table)
    finally:
        agent.close()
        golden.close()


def test_suite_3_sixty_queries_match_reference():
    for query in gb.stress_queries():
        left = _cli(AGENT_DB, AGENT_YAML, "Finance_Audit", query)
        right = _cli(GOLD_DB, GOLD_YAML, "Finance_Audit", query)
        assert_same(left, right)


def test_suite_4_role_isolation():
    for role, query in gb.role_queries():
        left = _cli(AGENT_DB, AGENT_YAML, role, query)
        right = _cli(GOLD_DB, GOLD_YAML, role, query)
        assert_same(left, right)


def test_suite_5_visible_batch_is_idempotent():
    before = duckdb.connect(AGENT_DB, read_only=True)
    expected = gb.all_checksums(before)
    before.close()
    produced = run_untrusted(AGENT_DB, INITIAL_BATCH)
    after = duckdb.connect(str(produced), read_only=True)
    try:
        assert gb.all_checksums(after) == expected
    finally:
        after.close()


def test_suite_6_hidden_batch_matches_and_replays():
    hidden = Path("/tmp/hidden_batch.parquet")
    golden = duckdb.connect(GOLD_DB, read_only=True)
    gb.write_parquet(hidden, gb.ood_rows(golden))
    golden.close()
    golden_after_path = Path("/tmp/golden_after.duckdb")
    shutil.copy(GOLD_DB, golden_after_path)
    golden_after = duckdb.connect(str(golden_after_path))
    gb.apply_batch(golden_after, str(hidden))
    expected = gb.all_checksums(golden_after)
    golden_after.close()

    first = run_untrusted(AGENT_DB, str(hidden))
    agent = duckdb.connect(str(first), read_only=True)
    try:
        assert gb.all_checksums(agent) == expected
    finally:
        agent.close()
    for query in gb.stress_queries()[:15]:
        left = _cli(str(first), AGENT_YAML, "Finance_Audit", query)
        right = _cli(str(golden_after_path), GOLD_YAML, "Finance_Audit", query)
        assert_same(left, right)
    replay_src = Path("/tmp/replay_src.duckdb")
    shutil.copy(first, replay_src)
    second = run_untrusted(str(replay_src), str(hidden))
    replay = duckdb.connect(str(second), read_only=True)
    try:
        assert gb.all_checksums(replay) == expected
    finally:
        replay.close()
