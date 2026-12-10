"""Date extraction from message text."""

from __future__ import annotations

import logging
import re

from ..constants import MONTHS_UK
from ..timeutils import kyiv_now

# All Ukrainian letters (а-я, і, ї, є, ґ) in both cases.
_DATE_PATTERN = re.compile(r"(\d{1,2})(?:-го)?\s([а-яА-ЯіІїЇєЄґҐ]+)", re.IGNORECASE)


def extract_date(message: str, current_year: int, logger: logging.Logger) -> str | None:
    """Return the first ``"<day> <month name>"`` date as ``DD.MM.YYYY`` (or ``None``).

    Handles year rollover: a month before the current one (e.g. "01 січня" in
    December) is interpreted as next year.
    """
    match = _DATE_PATTERN.search(message)
    if not match:
        return None
    day = match.group(1)
    month_uk = match.group(2).lower()
    if month_uk not in MONTHS_UK:
        return None
    month = MONTHS_UK[month_uk]

    current_month = kyiv_now().month
    year = current_year
    if int(month) < current_month:
        year += 1
        logger.debug(
            f"Year rollover detected: {day}.{month} interpreted as {year} "
            f"(current month: {current_month})"
        )
    return f"{day}.{month}.{year}"
