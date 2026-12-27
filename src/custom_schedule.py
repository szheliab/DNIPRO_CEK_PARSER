"""Backward-compatible import path: the code lives in ``cek_parser.custom_schedule``."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from cek_parser.custom_schedule import (  # noqa: F401
    CITY,
    QUEUE_HEADER,
    TIME_RANGE,
    build_custom_hours,
    is_other_city,
    parse_custom_schedule,
)
