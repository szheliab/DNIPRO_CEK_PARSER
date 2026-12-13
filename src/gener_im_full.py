#!/usr/bin/env python3
"""Всі черги за добу: gpv-all-today.png / gpv-all-tomorrow.png.

Тонка обгортка над ``cek_parser.images.full`` (збережена для CI та імпортів).
"""

import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from cek_parser.constants import DEFAULT_IMAGES_DIR as OUT_DIR  # noqa: F401
from cek_parser.images.full import main, plan_image_jobs
from cek_parser.timeutils import kyiv_now


def get_dates_to_generate(fact_data: dict[str, Any]) -> list[tuple[int, str, str, str]]:
    """Кортежі ``(timestamp, day_key, filename, date_label)`` для генерації."""
    jobs = plan_image_jobs(fact_data, kyiv_now().date())
    return [(int(job.day_key), job.day_key, job.filename, job.date_label) for job in jobs]


if __name__ == "__main__":
    sys.exit(main())
