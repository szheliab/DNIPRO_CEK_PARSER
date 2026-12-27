"""Logging configuration (timestamps in Kyiv time)."""

from __future__ import annotations

import logging
import os
import sys
from datetime import datetime

from .constants import KYIV_TZ, LOGGER_NAME


class KyivFormatter(logging.Formatter):
    """Formatter that renders record times in Europe/Kyiv."""

    def formatTime(self, record: logging.LogRecord, datefmt: str | None = None) -> str:
        moment = datetime.fromtimestamp(record.created, tz=KYIV_TZ)
        return moment.strftime(datefmt) if datefmt else moment.isoformat()


def setup_logging(log_level: str = "INFO") -> logging.Logger:
    """Log to stdout (``log_level``) and to ``logs/cek_scraper.log`` (DEBUG)."""
    log_dir = "logs"
    os.makedirs(log_dir, exist_ok=True)
    level = getattr(logging, log_level.upper())

    logger = logging.getLogger(LOGGER_NAME)
    logger.setLevel(level)

    console = logging.StreamHandler(sys.stdout)
    console.setLevel(level)
    console.setFormatter(
        KyivFormatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S %Z",
        )
    )

    file_handler = logging.FileHandler(os.path.join(log_dir, "cek_scraper.log"), encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(
        KyivFormatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(funcName)s:%(lineno)d - %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S %Z",
        )
    )

    logger.addHandler(console)
    logger.addHandler(file_handler)
    return logger
