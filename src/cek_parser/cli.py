"""Command line entry point: ``python src/cek_scraper.py --output out/cek.json``."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys

from .constants import DEFAULT_CHANNEL_URL, DEFAULT_OUTPUT, DEFAULT_REGION
from .http import create_session_with_retries
from .logging_setup import setup_logging
from .scraper import PowercutScraper
from .types import Document
from .validation import validate_json_structure


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Scrape powercut schedules from Telegram channel for ALL queues"
    )
    parser.add_argument(
        "--url",
        default=DEFAULT_CHANNEL_URL,
        help="Telegram channel URL (e.g., https://t.me/s/channelname)",
    )
    parser.add_argument("--start-date", help="Start date for filtering schedules (DD.MM.YYYY)")
    parser.add_argument("--end-date", help="End date for filtering schedules (DD.MM.YYYY)")
    parser.add_argument("--output", default=DEFAULT_OUTPUT, help="Output JSON file path")
    parser.add_argument("--region", default=DEFAULT_REGION, help="Region ID")
    parser.add_argument(
        "--log-level",
        default="DEBUG",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging level (default: DEBUG)",
    )
    return parser


def _load_existing(path: str, logger: logging.Logger) -> Document | None:
    if not os.path.exists(path):
        return None
    try:
        with open(path, encoding="utf-8") as f:
            data: Document = json.load(f)
        logger.info(f"Loaded existing data from {path}")
        return data
    except Exception as e:
        logger.warning(f"Could not load existing data: {e}")
        return None


def run(args: argparse.Namespace, logger: logging.Logger) -> None:
    session = None
    try:
        session = create_session_with_retries()
        scraper = PowercutScraper(
            channel_url=args.url,
            region_id=args.region,
            start_date=args.start_date,
            end_date=args.end_date,
            logger=logger,
            session=session,
        )

        schedules = scraper.scrape_messages()
        if not schedules:
            logger.warning("No schedules found")

        all_queues: set[float] = set()
        for date_schedules in schedules.values():
            all_queues.update(date_schedules.keys())

        data = scraper.generate_json(schedules, _load_existing(args.output, logger))

        if not validate_json_structure(data, logger):
            logger.error("Generated JSON has invalid structure")
            sys.exit(1)

        output_dir = os.path.dirname(args.output)
        if output_dir:
            os.makedirs(output_dir, exist_ok=True)
        with open(args.output, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)

        logger.info(f"✓ Successfully saved schedules to {args.output}")
        logger.info(f"  Found schedules for {len(schedules)} date(s)")
        logger.info(f"  Total queues found: {len(all_queues)} - {sorted(all_queues)}")
        custom_queues = {q for _, sched in scraper.custom_schedules.values() for q in sched}
        logger.info(f"  Custom queues found: {len(custom_queues)} - {sorted(custom_queues)}")
    finally:
        if session is not None:
            session.close()


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    logger = setup_logging(args.log_level)
    try:
        run(args, logger)
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
        sys.exit(0)
    except Exception as e:
        logger.error(f"Error: {e}", exc_info=True)
        sys.exit(1)
