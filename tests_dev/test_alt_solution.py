"""A second loader, built from staging tables, must still score 1.0."""

from pathlib import Path

from docker_gate import apply_inside_agent, build_images, grade

ALT = Path(__file__).resolve().parent / "alt_solution"


def test_staging_loader_scores_one(tmp_path: Path):
    build_images()
    dest = tmp_path / "alt"
    apply_inside_agent(
        dest,
        ALT,
        [
            "bash",
            "-lc",
            "cp /tmp/handoff/semantic.yaml /app/semantic.yaml && "
            "cp /tmp/handoff/run_etl.py /app/pipelines/run_etl.py && "
            "python3 /app/pipelines/run_etl.py",
        ],
    )
    assert grade(dest) == "1.0"
