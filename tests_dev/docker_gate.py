"""Build the two images and grade a directory of declared artifacts."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TASK = ROOT / "tasks" / "task-001-chasm-rls-backfill"
ARTIFACTS = {
    "warehouse.duckdb": "/app/warehouse.duckdb",
    "semantic.yaml": "/app/semantic.yaml",
    "run_etl.py": "/app/pipelines/run_etl.py",
}


def _base() -> list[str]:
    probe = subprocess.run(
        ["docker", "info"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    if probe.returncode == 0:
        return ["docker"]
    return ["sudo", "docker"]


def _run(args: list[str], **kwargs) -> subprocess.CompletedProcess:
    kwargs.setdefault("check", True)
    return subprocess.run([*_base(), *args], **kwargs)


def _out(args: list[str]) -> str:
    completed = _run(args, check=True, capture_output=True, text=True)
    return completed.stdout.strip()


def build_images() -> None:
    _run(["build", "-t", "task001-agent", str(TASK / "environment")])
    _run(["build", "-t", "task001-verifier", str(TASK / "tests")])


def export_null(dest: Path) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    container = _out(["create", "task001-agent"])
    try:
        for name, source in ARTIFACTS.items():
            _run(["cp", f"{container}:{source}", str(dest / name)])
    finally:
        _run(["rm", container])


def export_solved(dest: Path, script_dir: Path) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    container = _out(["run", "-d", "--user", "analyst", "task001-agent", "sleep", "infinity"])
    try:
        _run(["cp", str(script_dir), f"{container}:/tmp/handoff"])
        _run(["exec", "-u", "analyst", container, "bash", "/tmp/handoff/solve.sh"])
        for name, source in ARTIFACTS.items():
            _run(["cp", f"{container}:{source}", str(dest / name)])
    finally:
        _run(["rm", "-f", container])


def apply_inside_agent(dest: Path, workdir: Path, command: list[str]) -> None:
    """Start from the broken image, run a command, and keep the three artifacts."""
    dest.mkdir(parents=True, exist_ok=True)
    container = _out(["run", "-d", "--user", "analyst", "task001-agent", "sleep", "infinity"])
    try:
        _run(["cp", str(workdir), f"{container}:/tmp/handoff"])
        _run(["exec", "-u", "analyst", container, *command])
        for name, source in ARTIFACTS.items():
            _run(["cp", f"{container}:{source}", str(dest / name)])
    finally:
        _run(["rm", "-f", container])


def grade(artifact_dir: Path) -> str:
    container = _out(["run", "-d", "task001-verifier", "sleep", "infinity"])
    try:
        _run(["cp", str(artifact_dir / "warehouse.duckdb"), f"{container}:/app/warehouse.duckdb"])
        _run(["cp", str(artifact_dir / "semantic.yaml"), f"{container}:/app/semantic.yaml"])
        _run(["cp", str(artifact_dir / "run_etl.py"), f"{container}:/app/pipelines/run_etl.py"])
        _run(["exec", container, "bash", "/tests/test.sh"])
        reward = Path("/tmp/reward_gate.txt")
        log = Path("/tmp/reward_gate_pytest.txt")
        subprocess.run(["sudo", "rm", "-f", str(reward), str(log)], check=False)
        _run(["cp", f"{container}:/logs/verifier/reward.txt", str(reward)])
        _run(["cp", f"{container}:/logs/verifier/pytest.txt", str(log)])
        text = reward.read_text(encoding="utf-8").strip()
        if text != "1.0":
            print(log.read_text(encoding="utf-8")[-4000:])
        return text
    finally:
        _run(["rm", "-f", container])


def image_has_forbidden_names() -> str:
    completed = _run(
        [
            "run",
            "--rm",
            "task001-agent",
            "find",
            "/",
            "(",
            "-name",
            "*corrupt*",
            "-o",
            "-name",
            "*golden*",
            ")",
            "-print",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    return completed.stdout or ""
