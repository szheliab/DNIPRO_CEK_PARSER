#!/usr/bin/env python3
"""Entry point kept for CI and importers: the implementation lives in ``cek_parser``."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from cek_parser.cli import main
from cek_parser.constants import ALL_KNOWN_QUEUES, FULL_SCHEDULE_THRESHOLD  # noqa: F401
from cek_parser.http import create_session_with_retries  # noqa: F401
from cek_parser.logging_setup import setup_logging  # noqa: F401
from cek_parser.scraper import PowercutScraper  # noqa: F401
from cek_parser.validation import validate_json_structure  # noqa: F401

if __name__ == "__main__":
    main()
