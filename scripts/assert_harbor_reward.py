#!/usr/bin/env python3
"""Fail unless one Harbor trial finished with the expected reward."""

import json
import sys
from pathlib import Path


def main() -> None:
    job = Path(sys.argv[1])
    expected = float(sys.argv[2])
    summary = json.loads((job / "result.json").read_text(encoding="utf-8"))
    stats = summary["stats"]
    if stats["n_errored_trials"] != 0:
        raise SystemExit(
            f"{job.name}: {stats['n_errored_trials']} errored trials, "
            f"{stats['n_completed_trials']} completed"
        )
    trials = [
        path
        for path in job.iterdir()
        if path.is_dir() and (path / "result.json").exists()
    ]
    if len(trials) != 1:
        raise SystemExit(f"{job.name}: expected 1 trial, found {len(trials)}")
    trial = json.loads((trials[0] / "result.json").read_text(encoding="utf-8"))
    rewards = (trial.get("verifier_result") or {}).get("rewards") or {}
    reward = rewards.get("reward")
    if reward is None:
        raise SystemExit(f"{trials[0].name}: verifier reward is missing")
    if float(reward) != expected:
        raise SystemExit(f"{trials[0].name}: reward {reward} != {expected}")
    print(f"{trials[0].name} reward {float(reward):.1f}")


if __name__ == "__main__":
    main()
