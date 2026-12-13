"""Reading and selecting data from the exported JSON document."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from datetime import date, datetime
from pathlib import Path
from typing import Any

from ..constants import KYIV_TZ, MONTHS_UK_GENITIVE

_GROUP_RE = re.compile(r"(\d+)(?:\.(\d+))?")


def find_latest_json(directory: Path) -> Path:
    """Most recently modified ``*.json`` file in ``directory``.

    Raises:
        FileNotFoundError: if the directory holds no JSON files.
    """
    files = sorted(directory.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
    if not files:
        raise FileNotFoundError(
            f"No JSON files found in {directory}. Run the scraper first (cek_scraper.py)."
        )
    return files[0]


def load_document(path: Path) -> dict[str, Any]:
    """Read the exported JSON document."""
    if not path.exists():
        raise FileNotFoundError(f"JSON file not found: {path}")
    with path.open(encoding="utf-8") as file:
        document: dict[str, Any] = json.load(file)
    return document


def sorted_day_keys(fact_data: Mapping[str, Any]) -> list[str]:
    """``fact.data`` keys (Unix timestamps) in chronological order."""
    return sorted(fact_data, key=int)


def group_sort_key(group: str) -> tuple[int, int, str]:
    """Order queue keys by their main number (``GPV1.x`` < ``GPV2.x`` < ...).

    Queues with the same main number keep their order in the document (a stable sort),
    so a custom whole-number queue such as ``GPV1`` follows ``GPV1.1`` and ``GPV1.2``.
    """
    match = _GROUP_RE.search(group)
    if "GPV" in group and match:
        return 0, int(match[1]), ""
    return 1, 0, group


def day_from_key(day_key: str) -> date:
    """Kyiv calendar date of a ``fact.data`` key."""
    return datetime.fromtimestamp(int(day_key), KYIV_TZ).date()


def format_date(day: date) -> str:
    """``23.12.2025``."""
    return day.strftime("%d.%m.%Y")


def format_day_month(day: date) -> str:
    """Ukrainian day and month, e.g. ``3 грудня`` (independent of system locale)."""
    return f"{day.day} {MONTHS_UK_GENITIVE[day.month - 1]}"


def published_text(document: Mapping[str, Any]) -> str:
    """Publication time shown in the image footer."""
    fact = document.get("fact", {})
    return (
        fact.get("update")
        or document.get("lastUpdated")
        or datetime.now(KYIV_TZ).strftime("%d.%m.%Y")
    )
