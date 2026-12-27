"""Shared test helpers: fake Telegram pages and sessions."""

from __future__ import annotations

import html
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta

from cek_parser.constants import KYIV_TZ, MONTHS_UK_GENITIVE

LOGGER = logging.getLogger("tests")


def kyiv_today() -> datetime:
    return datetime.now(KYIV_TZ).replace(hour=0, minute=0, second=0, microsecond=0)


def ukrainian_date(moment: datetime) -> str:
    """``10 грудня`` - the way channel messages name a day."""
    return f"{moment.day} {MONTHS_UK_GENITIVE[moment.month - 1]}"


def message_widget(text: str, posted: datetime) -> str:
    body = html.escape(text).replace("\n", "<br/>")
    return (
        '<div class="tgme_widget_message">'
        f'<div class="tgme_widget_message_text">{body}</div>'
        '<span class="tgme_widget_message_meta">'
        '<a class="tgme_widget_message_date" href="#">'
        f'<time datetime="{posted.isoformat()}" class="time">x</time></a></span>'
        "</div>"
    )


def page(*widgets: str) -> bytes:
    return f"<html><body>{''.join(widgets)}</body></html>".encode()


class _Response:
    def __init__(self, content: bytes) -> None:
        self.content = content

    def raise_for_status(self) -> None:
        return None


@dataclass
class FakeSession:
    content: bytes

    def get(self, url: str, timeout: float | None = None) -> _Response:
        return _Response(self.content)

    def close(self) -> None:
        return None


def full_schedule_text(day_label: str, outage: str = "07:00-10:00") -> str:
    """A 12-queue schedule in the "🔹 Черга X" format."""
    queues = [f"{n}.{m}" for n in range(1, 7) for m in (1, 2)]
    start, end = outage.split("-")
    lines = [f"Графік відключень на {day_label}"]
    lines += [f"🔹 Черга {q}\n{start}-{end}" for q in queues]
    return "\n".join(lines)


def hours_ago(hours: float) -> datetime:
    return datetime.now(KYIV_TZ) - timedelta(hours=hours)
