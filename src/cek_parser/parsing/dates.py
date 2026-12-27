"""Date extraction from message text."""

from __future__ import annotations

import logging
import re
from datetime import date, datetime, timedelta

from ..constants import DATE_FORMAT, KYIV_TZ, MONTHS_UK
from ..timeutils import kyiv_now

# All Ukrainian letters (а-я, і, ї, є, ґ) in both cases.
_DATE_PATTERN = re.compile(r"(\d{1,2})(?:-го)?\s([а-яА-ЯіІїЇєЄґҐ]+)", re.IGNORECASE)

# A schedule is posted for a day close to the post: from the day before to two weeks ahead
_PLAUSIBLE_BEFORE = timedelta(days=1)
_PLAUSIBLE_AFTER = timedelta(days=14)


def _find_day_months(message: str) -> list[tuple[int, int]]:
    """``(day, month)`` of every "<day> <month name>" pair, in text order."""
    return [
        (int(match.group(1)), int(MONTHS_UK[match.group(2).lower()]))
        for match in _DATE_PATTERN.finditer(message)
        if match.group(2).lower() in MONTHS_UK
    ]


def _date_near_post(
    day_months: list[tuple[int, int]], posted_day: date, logger: logging.Logger
) -> date | None:
    """The day a message is about, judged by the day it was posted (``None`` if unclear).

    The first plausible date wins, in whichever year it is near the post. If there is none,
    the month is taken for a typo when the day number is the post day or the next one:
    "27 листопада" (or the impossible "31 листопада") posted the evening before 27 (31)
    December.
    """
    for day, month in day_months:
        for year in (posted_day.year, posted_day.year + 1, posted_day.year - 1):
            try:
                found = date(year, month, day)
            except ValueError:
                continue
            if posted_day - _PLAUSIBLE_BEFORE <= found <= posted_day + _PLAUSIBLE_AFTER:
                return found

    for day, month in day_months:
        for candidate in (posted_day, posted_day + timedelta(days=1)):
            if candidate.day == day:
                logger.warning(
                    f"Mistyped month: {day:02d}.{month:02d} in a message posted "
                    f"{posted_day:%d.%m.%Y}, using {candidate:%d.%m.%Y}"
                )
                return candidate
    return None


def extract_date(
    message: str,
    current_year: int,
    logger: logging.Logger,
    posted: datetime | None = None,
) -> str | None:
    """Return the ``"<day> <month name>"`` date of a message as ``DD.MM.YYYY`` (or ``None``).

    The day is zero-padded (``"5 грудня"`` -> ``"05.12.2026"``). Pairs whose word is
    not a month ("15 хвилин") and impossible dates ("31 листопада") are skipped.

    With ``posted`` (the post time) the date is first looked for near the post, which also
    corrects a mistyped month (see ``_date_near_post``).

    Otherwise it is the first possible date. A month before the current one (e.g.
    "01 січня" in December) is interpreted as next year. ``current_year`` must be the Kyiv
    year, as the current month is taken from Kyiv time.
    """
    day_months = _find_day_months(message)

    if posted:
        near = _date_near_post(day_months, posted.astimezone(KYIV_TZ).date(), logger)
        if near:
            return near.strftime(DATE_FORMAT)

    current_month = kyiv_now().month
    for day, month in day_months:
        year = current_year
        if month < current_month:
            year += 1
            logger.debug(
                f"Year rollover detected: {day}.{month:02d} interpreted as {year} "
                f"(current month: {current_month})"
            )
        try:
            # Zero-padded like dates taken from the post time, so both name the same day
            return date(year, month, day).strftime(DATE_FORMAT)
        except ValueError:
            logger.warning(f"Ignoring impossible date {day}.{month:02d} in a message")
    return None
