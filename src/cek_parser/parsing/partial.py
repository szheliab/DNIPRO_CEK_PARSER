"""Detection of partial schedule updates ("зміни на 15 січня з 19:00 до 24:00")."""

from __future__ import annotations

import re

_PARTIAL_PATTERNS = [
    r"зміни.*на\s+\d+\s+[а-яА-ЯіІїЇєЄґҐ]+\s+з\s+\d{2}:\d{2}",
    r"зміни.*ГПВ.*з\s+\d{2}:\d{2}",
    r"повідомляємо\s+про\s+зміни.*з\s+\d{2}:\d{2}",
]

_HEADER_RANGE = re.compile(r"з\s+(\d{1,2}:\d{2})\s+(?:до|по)\s+(\d{1,2}:\d{2})", re.IGNORECASE)


def is_partial_schedule_update(message: str) -> bool:
    """True if the message changes only a part of the day (not a full schedule)."""
    return any(re.search(p, message, re.IGNORECASE) for p in _PARTIAL_PATTERNS)


def extract_time_range_from_header(message: str) -> tuple[str, str] | None:
    """Time range ``("19:00", "24:00")`` from the first 200 characters, if any."""
    match = _HEADER_RANGE.search(message[:200])
    if match:
        return (match.group(1).zfill(5), match.group(2).zfill(5))
    return None
