"""Small time helpers."""

from __future__ import annotations

from datetime import datetime

from .constants import DATETIME_FORMAT, KYIV_TZ


def kyiv_now() -> datetime:
    """Current time in Europe/Kyiv."""
    return datetime.now(KYIV_TZ)


def kyiv_midnight(moment: datetime | None = None) -> datetime:
    """Start of the day (Kyiv) of ``moment`` (default: now)."""
    moment = moment or kyiv_now()
    return moment.replace(hour=0, minute=0, second=0, microsecond=0)


def normalize_end_time(start: str, end: str) -> str:
    """``20:00-00:00`` means "until midnight": turn the ``00:00`` end into ``24:00``."""
    return "24:00" if end == "00:00" and start != "00:00" else end


def parse_slot_time(date: str, clock: str) -> datetime:
    """Parse ``DD.MM.YYYY`` + ``HH:MM`` (naive datetime)."""
    return datetime.strptime(f"{date} {clock}", DATETIME_FORMAT)
