"""Sanity checks of the GitHub Actions workflows."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

WORKFLOWS = Path(__file__).parent.parent / ".github" / "workflows"


def load(name: str) -> dict[str, Any]:
    loaded: dict[str, Any] = yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))
    # PyYAML parses the key ``on`` as boolean True
    loaded["on"] = loaded.pop(True, loaded.get("on"))
    return loaded


def test_squash_runs_weekly_and_on_demand() -> None:
    triggers = load("squash_history.yml")["on"]
    assert triggers["schedule"] == [{"cron": "0 3 * * 0"}]
    assert "workflow_dispatch" in triggers


def test_squash_and_updates_never_push_concurrently() -> None:
    squash = load("squash_history.yml")["concurrency"]
    update = load("update_schedules.yml")["concurrency"]
    assert squash["group"] == update["group"] == "repo-write"
    assert squash["cancel-in-progress"] is False
    assert update["cancel-in-progress"] is False


def test_squash_needs_write_permission_and_full_history() -> None:
    workflow = load("squash_history.yml")
    assert workflow["permissions"] == {"contents": "write"}
    checkout = workflow["jobs"]["squash"]["steps"][0]
    assert checkout["with"]["fetch-depth"] == 0


def test_squash_pushes_with_a_lease() -> None:
    script = next(
        step["run"]
        for step in load("squash_history.yml")["jobs"]["squash"]["steps"]
        if "run" in step and "commit-tree" in step["run"]
    )
    assert "--force-with-lease" in script
    assert "git push --force " not in script


def test_update_workflow_still_runs_the_entry_scripts() -> None:
    text = (WORKFLOWS / "update_schedules.yml").read_text(encoding="utf-8")
    for command in (
        "python src/cek_scraper.py",
        "--output out/cek.json",
        "python src/gener_im_full.py",
        "python src/gener_im_1_G.py",
    ):
        assert command in text
