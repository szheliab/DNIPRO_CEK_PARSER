"""Reading messages out of the ``t.me/s/<channel>`` HTML page."""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from bs4 import BeautifulSoup

from ..constants import KYIV_TZ


def extract_message_timestamp(message_widget: Any, logger: logging.Logger) -> datetime | None:
    """Post time of a message widget in Kyiv time (``None`` if it cannot be found).

    Selector: ``.tgme_widget_message_meta a.tgme_widget_message_date time.time``.
    """
    try:
        meta_div = message_widget.find(class_="tgme_widget_message_meta")
        if meta_div:
            date_link = meta_div.find("a", class_="tgme_widget_message_date")
            if date_link:
                time_tag = date_link.find("time", class_="time", attrs={"datetime": True})
                if time_tag:
                    return datetime.fromisoformat(time_tag["datetime"]).astimezone(KYIV_TZ)
    except Exception as e:
        logger.warning(f"Could not extract message timestamp: {e}")
    return None


def iter_messages(content: bytes, logger: logging.Logger) -> list[tuple[str, datetime | None]]:
    """``(text, timestamp)`` of every text message on the page, in page order."""
    soup = BeautifulSoup(content, "html.parser")
    messages: list[tuple[str, datetime | None]] = []
    for widget in soup.find_all("div", class_="tgme_widget_message"):
        timestamp = extract_message_timestamp(widget, logger)
        text_div = widget.find("div", class_="tgme_widget_message_text")
        if not text_div:
            continue
        # <br> -> newline, otherwise the queue and the time run together
        for br in text_div.find_all("br"):
            br.replace_with("\n")
        messages.append((text_div.get_text(), timestamp))
    return messages
