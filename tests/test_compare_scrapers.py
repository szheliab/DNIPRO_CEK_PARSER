"""The live-comparison script: intended differences must not fail it, regressions must."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

SCRIPT = Path(__file__).parent.parent / "scripts" / "compare_scrapers.py"


def load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location("compare_scrapers", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def document(queue_state: str) -> dict[str, Any]:
    return {
        "fact": {"data": {"1": {"GPV1.1": {"1": queue_state}}}, "today": 1},
        "lastUpdated": "now",
    }


@pytest.fixture
def script(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    module = load_script()
    docs = {"baseline": document("yes"), "candidate": document("no")}
    monkeypatch.setattr(module, "scrape", lambda checkout, output: docs[checkout.name])
    monkeypatch.setattr(module, "run_tests", lambda checkout: (0, "1 passed"))
    return module


def run(module: ModuleType, tmp_path: Path) -> tuple[bool, list[str]]:
    result: tuple[bool, list[str]] = module.compare(
        tmp_path / "baseline", tmp_path / "candidate", tmp_path
    )
    return result


def test_difference_without_cancel_or_prolong_message_fails(
    script: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(script, "has_semantic_change_messages", lambda: False)
    ok, report = run(script, tmp_path)
    assert not ok
    assert not any("EXPECTED" in line for line in report)


def test_difference_with_cancel_or_prolong_message_is_expected(
    script: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(script, "has_semantic_change_messages", lambda: True)
    ok, report = run(script, tmp_path)
    assert ok
    assert any("EXPECTED" in line for line in report)


def test_failing_candidate_tests_fail_even_with_expected_differences(
    script: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(script, "has_semantic_change_messages", lambda: True)
    monkeypatch.setattr(script, "run_tests", lambda checkout: (1, "1 failed"))
    ok, _ = run(script, tmp_path)
    assert not ok
