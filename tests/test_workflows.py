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


def test_squash_is_not_queued_behind_schedule_updates() -> None:
    """A shared concurrency group would let frequent update runs cancel the pending squash."""
    squash = load("squash_history.yml")
    update = load("update_schedules.yml")
    assert squash["concurrency"]["group"] != (update.get("concurrency") or {}).get("group")
    steps = squash["jobs"]["squash"]["steps"]
    assert any("update_schedules.yml" in step.get("run", "") for step in steps)
    assert squash["permissions"]["actions"] == "read"


def test_squash_needs_write_permission_and_a_short_fetch() -> None:
    workflow = load("squash_history.yml")
    assert workflow["permissions"]["contents"] == "write"
    checkout = workflow["jobs"]["squash"]["steps"][0]
    assert checkout["with"]["fetch-depth"] == 2
    assert "SQUASH_TOKEN" in checkout["with"]["token"]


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


def test_comparison_is_hourly_and_read_only() -> None:
    workflow = load("compare_scrapers.yml")
    assert workflow["on"]["schedule"] == [{"cron": "17 * * * *"}]
    assert workflow["permissions"] == {"contents": "read"}
    text = (WORKFLOWS / "compare_scrapers.yml").read_text(encoding="utf-8")
    assert "scripts/compare_scrapers.py" in text
    assert "git push" not in text


def _step(workflow: dict[str, Any], job: str, name: str) -> dict[str, Any]:
    steps = workflow["jobs"][job]["steps"]
    return next(step for step in steps if step.get("name") == name)


def test_manual_squash_never_targets_another_branch() -> None:
    """A manual run from a feature branch must not squash that branch."""
    workflow = load("squash_history.yml")
    checkout = _step(workflow, "squash", "Checkout repository")
    assert checkout["with"]["ref"] == "${{ github.event.repository.default_branch }}"
    squash = _step(workflow, "squash", "Squash history into a single commit")
    assert squash["env"]["BRANCH"] == "${{ github.event.repository.default_branch }}"
    assert "GITHUB_REF_NAME" not in squash["run"]


def test_scheduled_comparison_uses_the_candidate_branch() -> None:
    """On a schedule github.ref_name is main, which would compare main with itself."""
    workflow = load("compare_scrapers.yml")
    ref = _step(workflow, "compare", "Checkout candidate")["with"]["ref"]
    assert "refactor/modular" in ref
