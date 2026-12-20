"""End-to-end run of the CLI against a fake page: writes out/cek.json in place."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from cek_parser import cli, document
from cek_parser.http import create_session_with_retries

from .helpers import (
    FakeSession,
    full_schedule_text,
    hours_ago,
    kyiv_today,
    message_widget,
    page,
    ukrainian_date,
)


def test_cli_writes_the_document(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    label = ukrainian_date(kyiv_today())
    fake = FakeSession(page(message_widget(full_schedule_text(label), hours_ago(1))))
    monkeypatch.setattr(cli, "create_session_with_retries", lambda: fake)
    monkeypatch.chdir(tmp_path)

    output = tmp_path / "out" / "cek.json"
    cli.main(["--output", str(output), "--log-level", "ERROR"])

    result = json.loads(output.read_text("utf-8"))
    assert result["regionId"] == "dnipro"
    assert len(result["fact"]["data"]) == 1
    assert (tmp_path / "logs" / "cek_scraper.log").exists()


def test_cli_merges_into_existing_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    label = ukrainian_date(kyiv_today())
    fake = FakeSession(page(message_widget(full_schedule_text(label), hours_ago(1))))
    monkeypatch.setattr(cli, "create_session_with_retries", lambda: fake)
    monkeypatch.chdir(tmp_path)
    output = tmp_path / "cek.json"
    existing = document.create_json_structure("dnipro")
    existing["custom"] = {"data": {}}
    output.write_text(json.dumps(existing), encoding="utf-8")

    cli.main(["--output", str(output), "--log-level", "ERROR"])

    result = json.loads(output.read_text("utf-8"))
    assert "custom" not in result  # legacy section is dropped
    assert result["fact"]["data"]


def test_cli_exits_with_error_when_page_cannot_be_fetched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Broken(FakeSession):
        def get(self, url: str, timeout: float | None = None):  # type: ignore[no-untyped-def]
            import requests

            raise requests.exceptions.ConnectionError("boom")

    monkeypatch.setattr(cli, "create_session_with_retries", lambda: Broken(b""))
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["--output", str(tmp_path / "cek.json"), "--log-level", "ERROR"])
    assert exit_info.value.code == 1
    assert not (tmp_path / "cek.json").exists()


def test_session_has_browser_user_agent_and_retries() -> None:
    session = create_session_with_retries()
    assert "Mozilla" in session.headers["User-Agent"]
    adapter = session.get_adapter("https://t.me")
    assert adapter.max_retries.total == 3  # type: ignore[attr-defined]
