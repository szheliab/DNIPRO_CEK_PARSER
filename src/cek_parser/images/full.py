"""Image with the outage schedule of ALL queues for one day.

Produces ``gpv-all-today.png`` and ``gpv-all-tomorrow.png``.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from PIL import Image, ImageDraw

from ..constants import (
    DEFAULT_IMAGES_DIR,
    DEFAULT_LOG_FILE,
    DEFAULT_OUT_DIR,
    HOURS_PER_DAY,
)
from ..timeutils import kyiv_now
from .config import (
    BACKGROUND,
    FOOTER_COLOR,
    FULL_LAYOUT,
    GRID_COLOR,
    HEADER_BG,
    TABLE_BG,
    TEXT_COLOR,
)
from .data import (
    day_from_key,
    find_latest_json,
    format_date,
    group_sort_key,
    load_document,
    published_text,
    sorted_day_keys,
)
from .drawing import (
    draw_centered_text,
    draw_grid,
    draw_hour_cells,
    draw_legend,
    save_scaled,
    text_size,
)
from .fonts import load_font
from .logs import configure_image_logging

logger = logging.getLogger(__name__)

TODAY_FILENAME = "gpv-all-today.png"
TOMORROW_FILENAME = "gpv-all-tomorrow.png"

_LAYOUT = FULL_LAYOUT
_TITLE_FONT_SIZE = 34
_HOUR_FONT_SIZE = 15
_GROUP_FONT_SIZE = 20
_SMALL_FONT_SIZE = 16
_LEGEND_FONT_SIZE = 14
_HOUR_LINE_GAP = 15


@dataclass(frozen=True)
class ImageJob:
    """One image to generate."""

    day_key: str
    filename: str
    date_label: str


def plan_image_jobs(fact_data: Mapping[str, Any], today: date) -> list[ImageJob]:
    """Decide which days become which image files.

    Today -> ``gpv-all-today.png``, tomorrow -> ``gpv-all-tomorrow.png``. If the
    data holds a single other date it is rendered as "today"; if nothing
    matches, the latest date is used as "today".

    Raises:
        ValueError: if ``fact_data`` is empty.
    """
    if not fact_data:
        raise ValueError("Немає доступних дат у fact.data")

    day_keys = sorted_day_keys(fact_data)
    jobs: list[ImageJob] = []
    for day_key in day_keys:
        day = day_from_key(day_key)
        days_ahead = (day - today).days
        if days_ahead == 0:
            filename = TODAY_FILENAME
        elif days_ahead == 1:
            filename = TOMORROW_FILENAME
        elif len(day_keys) == 1:
            filename = TODAY_FILENAME
        else:
            logger.info("Знайдено іншу дату: %s, різниця днів: %d", format_date(day), days_ahead)
            continue
        jobs.append(ImageJob(day_key, filename, format_date(day)))

    if not jobs:
        last = day_keys[-1]
        label = format_date(day_from_key(last))
        logger.info("Використовую останню дату як today: %s", label)
        jobs.append(ImageJob(last, TODAY_FILENAME, label))
    return jobs


def _draw_hour_header(draw: ImageDraw.ImageDraw, index: int) -> None:
    layout = _LAYOUT
    font = load_font(_HOUR_FONT_SIZE)
    x0 = layout.cell_x0(index)
    draw.rectangle(
        [x0, layout.hour_y0, x0 + layout.cell_w, layout.table_y0],
        fill=HEADER_BG,
        outline=GRID_COLOR,
    )

    lines = [f"{index:02d}", "-", f"{(index + 1) % HOURS_PER_DAY:02d}"]
    sizes = [text_size(draw, line, font) for line in lines]
    total_height = sum(height for _, height in sizes) + _HOUR_LINE_GAP * (len(lines) - 1)
    y = layout.hour_y0 + (layout.hour_row_h - total_height) / 2
    for line, (width, height) in zip(lines, sizes, strict=True):
        draw.text((x0 + (layout.cell_w - width) / 2, y), line, fill=TEXT_COLOR, font=font)
        y += height + _HOUR_LINE_GAP


def render_full_schedule(document: Mapping[str, Any], day_key: str, date_label: str) -> Image.Image:
    """Render all queues of one day (``day_key`` from ``fact.data``) at 1x scale."""
    layout = _LAYOUT
    preset = document.get("preset") or {}
    day_map = document["fact"]["data"].get(day_key, {})
    groups = sorted(day_map, key=group_sort_key)
    n_rows = max(1, len(groups))

    image = Image.new("RGB", (layout.width, layout.height(n_rows)), BACKGROUND)
    draw = ImageDraw.Draw(image)

    # Title
    title = f"Графік погодинних відключень на {date_label}"
    title_font = load_font(_TITLE_FONT_SIZE, bold=True)
    title_w, _ = text_size(draw, title, title_font)
    table_w = layout.left_col_w + HOURS_PER_DAY * layout.cell_w
    draw.text(
        (layout.spacing + (table_w - title_w) / 2, layout.spacing + 6),
        title,
        fill=TEXT_COLOR,
        font=title_font,
    )

    # Table background, hour header and "Група" corner cell
    table_y1 = layout.table_y1(n_rows)
    draw.rectangle(
        [layout.table_x0, layout.table_y0, layout.table_x1, table_y1],
        fill=TABLE_BG,
        outline=GRID_COLOR,
    )
    for index in range(HOURS_PER_DAY):
        _draw_hour_header(draw, index)
    corner = (layout.table_x0, layout.hour_y0, layout.table_x0 + layout.left_col_w, layout.table_y0)
    draw.rectangle(list(corner), fill=HEADER_BG, outline=GRID_COLOR)
    draw_centered_text(draw, "Група", load_font(_HOUR_FONT_SIZE), corner)

    # Rows: queue label + 24 hour cells
    group_font = load_font(_GROUP_FONT_SIZE)
    for row, group in enumerate(groups):
        y0 = layout.table_y0 + row * layout.cell_h
        label_box = (layout.table_x0, y0, layout.table_x0 + layout.left_col_w, y0 + layout.cell_h)
        draw.rectangle(list(label_box), fill=TABLE_BG, outline=GRID_COLOR)
        draw_centered_text(draw, group.replace("GPV", "").strip(), group_font, label_box)

        hours = day_map.get(group)
        draw_hour_cells(draw, layout, y0, hours if isinstance(hours, dict) else {})

    draw_grid(draw, layout, n_rows)

    # Legend and footer
    legend_y = table_y1 + 15
    draw_legend(draw, layout, legend_y, load_font(_LEGEND_FONT_SIZE), preset)

    footer = f"Опубліковано {published_text(document)}"
    footer_font = load_font(_SMALL_FONT_SIZE)
    footer_w, _ = text_size(draw, footer, footer_font)
    draw.text(
        (layout.width - footer_w - layout.spacing, legend_y + layout.legend_box + 20),
        footer,
        fill=FOOTER_COLOR,
        font=footer_font,
    )
    return image


def generate_full_images(document: Mapping[str, Any], output_dir: Path, today: date) -> list[Path]:
    """Render and save the "today"/"tomorrow" images; returns the written paths."""
    fact = document.get("fact", {})
    if "today" not in fact or "data" not in fact:
        raise ValueError("JSON не містить ключі 'fact.today' або 'fact.data'")

    jobs = plan_image_jobs(fact["data"], today)
    logger.info("📅 Буде згенеровано %d зображень(я)", len(jobs))

    written: list[Path] = []
    for job in jobs:
        logger.info("🖼️ Генерую %s для дати %s", job.filename, job.date_label)
        path = output_dir / job.filename
        save_scaled(render_full_schedule(document, job.day_key, job.date_label), path)
        logger.info("✅ Збережено %s", path)
        written.append(path)
    return written


def main() -> int:
    """CLI: render all-queue images from the newest JSON in ``out/``."""
    log = logging.getLogger(__name__)
    configure_image_logging("gener_im_full", DEFAULT_LOG_FILE)
    try:
        json_path = find_latest_json(DEFAULT_OUT_DIR)
    except OSError as error:
        log.error("❌ Помилка при завантаженні JSON: %s", error)
        return 1
    log.info("▶️ Запускаю генерацію зображень з %s", json_path)
    try:
        generate_full_images(load_document(json_path), DEFAULT_IMAGES_DIR, kyiv_now().date())
    except (OSError, ValueError, KeyError) as error:
        log.error("❌ Помилка під час рендерингу: %s", error)
        raise
    return 0
