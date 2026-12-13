"""push_schedule_update.sh against real git repositories (a squash landing mid-run)."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parent.parent / ".github" / "scripts" / "push_schedule_update.sh"

pytestmark = pytest.mark.skipif(
    shutil.which("git") is None or shutil.which("bash") is None, reason="needs git and bash"
)

_ENV = {
    **os.environ,
    "GIT_AUTHOR_NAME": "test",
    "GIT_AUTHOR_EMAIL": "test@example.invalid",
    "GIT_COMMITTER_NAME": "test",
    "GIT_COMMITTER_EMAIL": "test@example.invalid",
    "GIT_CONFIG_GLOBAL": os.devnull,
    "GIT_CONFIG_NOSYSTEM": "1",
}


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=cwd, env=_ENV, check=True, capture_output=True, text=True
    ).stdout.strip()


def push_update(cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(SCRIPT), "main", "Update schedules"],
        cwd=cwd,
        env=_ENV,
        capture_output=True,
        text=True,
    )


@pytest.fixture
def repos(tmp_path: Path) -> tuple[Path, Path, Path]:
    """(remote, checkout of the update run, another clone used to move the branch)."""
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(remote))
    seed = tmp_path / "seed"
    git(tmp_path, "clone", "-q", str(remote), str(seed))
    (seed / "out").mkdir()
    (seed / "out" / "cek.json").write_text('{"v": 1}\n')
    (seed / "README.md").write_text("readme\n")
    git(seed, "add", ".")
    git(seed, "commit", "-q", "-m", "seed")
    git(seed, "push", "-q", "origin", "HEAD:main")
    for number in (2, 3):  # some history for the squash to remove
        (seed / "README.md").write_text(f"readme {number}\n")
        git(seed, "commit", "-q", "-am", f"commit {number}")
    git(seed, "push", "-q", "origin", "HEAD:main")

    # Like actions/checkout: a shallow clone
    run = tmp_path / "run"
    git(tmp_path, "clone", "-q", "--depth=1", f"file://{remote}", str(run))
    (run / "out" / "cek.json").write_text('{"v": 2}\n')
    return remote, run, seed


def remote_file(remote: Path, path: str) -> str:
    return git(remote, "show", f"main:{path}")


def test_pushes_normally(repos: tuple[Path, Path, Path]) -> None:
    remote, run, _ = repos
    result = push_update(run)
    assert result.returncode == 0, result.stderr
    assert remote_file(remote, "out/cek.json") == '{"v": 2}'


def test_commits_on_top_of_a_squash_that_landed_mid_run(
    repos: tuple[Path, Path, Path],
) -> None:
    remote, run, other = repos
    # The weekly squash: one root commit with the same tree, force-pushed
    root = git(other, "commit-tree", "HEAD^{tree}", "-m", "Squash history")
    git(other, "push", "-q", "--force", "origin", f"{root}:refs/heads/main")

    result = push_update(run)

    assert result.returncode == 0, result.stderr
    assert "history squash" in result.stdout
    assert remote_file(remote, "out/cek.json") == '{"v": 2}'
    assert git(remote, "rev-parse", "main~1") == root
    assert git(remote, "rev-list", "--count", "main") == "2"


def test_leaves_publishing_to_the_next_run_when_files_changed(
    repos: tuple[Path, Path, Path],
) -> None:
    remote, run, other = repos
    (other / "out" / "cek.json").write_text('{"v": "other run"}\n')
    git(other, "commit", "-q", "-am", "another update run")
    git(other, "push", "-q", "origin", "HEAD:main")

    result = push_update(run)

    assert result.returncode == 0, result.stderr
    assert "::warning::" in result.stdout
    assert remote_file(remote, "out/cek.json") == '{"v": "other run"}'


def test_nothing_to_commit(repos: tuple[Path, Path, Path]) -> None:
    remote, run, _ = repos
    git(run, "checkout", "-q", "--", "out")
    before = git(remote, "rev-parse", "main")
    result = push_update(run)
    assert result.returncode == 0, result.stderr
    assert "No changes to commit" in result.stdout
    assert git(remote, "rev-parse", "main") == before
