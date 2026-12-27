"""Console + file logging for the image generators (Kyiv timestamps, ``[name]`` tag)."""

from __future__ import annotations

import logging
import sys
from pathlib import Path

from ..logging_setup import KyivFormatter

LOG_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"
IMAGES_LOGGER = "cek_parser.images"


def configure_image_logging(name: str, log_file: Path | None = None) -> logging.Logger:
    """Print ``<time> [<name>] <message>`` to stdout and append it to ``log_file``."""
    # Image modules log to ``cek_parser.images.*``; their records reach this handler.
    logger = logging.getLogger(IMAGES_LOGGER)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    formatter = KyivFormatter(f"%(asctime)s [{name}] %(message)s", datefmt=LOG_DATE_FORMAT)
    if not logger.handlers:
        console = logging.StreamHandler(sys.stdout)
        console.setFormatter(formatter)
        logger.addHandler(console)
        if log_file is not None:
            log_file.parent.mkdir(parents=True, exist_ok=True)
            file_handler = logging.FileHandler(log_file, encoding="utf-8")
            file_handler.setFormatter(formatter)
            logger.addHandler(file_handler)
    return logger
