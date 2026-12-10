"""Parser of CEK (Dnipro) outage schedules published in a Telegram channel."""

from .scraper import PowercutScraper

__all__ = ["PowercutScraper"]
