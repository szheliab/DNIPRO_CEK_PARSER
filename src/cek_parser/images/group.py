"""Image with the outage schedule of ONE queue for up to two days.

Produces ``gpv-<queue>-emergency.png`` for every queue found in the data.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from PIL import Image, ImageDraw

from ..constants import (
    DEFAULT_IMAGES_DIR,
    DEFAULT_LOG_FILE,
    DEFAULT_OUT_DIR,
    HOURS_PER_DAY,
)
from .config import (
    BACKGROUND,
    FOOTER_COLOR,
    GRID_COLOR,
    GROUP_LAYOUT,
    HEADER_BG,
    POSSIBLE_COLOR,
    TABLE_BG,
    TEXT_COLOR,
)
from .data import (
    day_from_key,
    find_latest_json,
    format_day_month,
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
from .states import DEFAULT_DESCRIPTIONS

logger = logging.getLogger(__name__)

MAX_DAYS = 2

_LAYOUT = GROUP_LAYOUT
_TITLE_FONT_SIZE = 36
_HOUR_FONT_SIZE = 15
_DATE_FONT_SIZE = 20
_SMALL_FONT_SIZE = 16
_LEGEND_FONT_SIZE = 16
_BADGE_PADDING = 12
_BADGE_RADIUS = 20
_BADGE_EXTRA_HEIGHT = 10
_BADGE_BORDER_WIDTH = 3

# Wording used when the document has no ``preset.time_type``.
_LEGEND_DEFAULTS = {
    **DEFAULT_DESCRIPTIONS,
    "yes": "Електроенергія розподіляється",
    "no": "Електроенергія відсутня",
}


def select_days(document: Mapping[str, Any], max_days: int = MAX_DAYS) -> list[str]:
    """The first ``max_days`` days (chronologically) of ``fact.data``."""
    fact_data = document.get("fact", {}).get("data", {})
    day_keys = sorted_day_keys(fact_data)[:max_days]
    if not day_keys:
        raise ValueError("У JSON немає дат для відображення")
    return day_keys


def list_groups(document: Mapping[str, Any]) -> list[str]:
    """Queue keys (e.g. ``GPV1.1``) present on the displayed days, first appearance first.

    Days may carry different queues (e.g. custom queues only on one day).
    """
    fact_data = document.get("fact", {}).get("data", {})
    day_keys = sorted_day_keys(fact_data)[:MAX_DAYS]
    if not day_keys:
        raise ValueError("JSON не містить даних фактів")
    groups: list[str] = []
    for day_key in day_keys:
        groups.extend(group for group in fact_data[day_key] if group not in groups)
    return groups


def output_filename(group: str) -> str:
    """``GPV1.2`` -> ``gpv-1-2-emergency.png``."""
    return f"gpv-{group.replace('GPV', '').replace('.', '-')}-emergency.png"


def _draw_header(draw: ImageDraw.ImageDraw, group: str) -> None:
    layout = _LAYOUT
    font = load_font(_TITLE_FONT_SIZE, bold=True)
    draw.text((layout.spacing, layout.spacing), "Графік відключень:", fill=TEXT_COLOR, font=font)

    label = f"Група {group.replace('GPV', '')}"
    label_w, label_h = text_size(draw, label, font)
    right_edge = layout.width - layout.spacing
    badge = (
        right_edge - label_w - 2 * _BADGE_PADDING,
        layout.spacing,
        right_edge,
        layout.spacing + label_h + _BADGE_EXTRA_HEIGHT,
    )
    draw.rounded_rectangle(
        list(badge),
        radius=_BADGE_RADIUS,
        fill=POSSIBLE_COLOR,
        outline=TEXT_COLOR,
        width=_BADGE_BORDER_WIDTH,
    )
    draw_centered_text(draw, label, font, badge)


def _draw_hour_header(draw: ImageDraw.ImageDraw, index: int) -> None:
    layout = _LAYOUT
    font = load_font(_HOUR_FONT_SIZE)
    x0 = layout.cell_x0(index)
    draw.rectangle(
        [x0, layout.hour_y0, x0 + layout.cell_w, layout.table_y0],
        fill=HEADER_BG,
        outline=GRID_COLOR,
    )

    lines = [f"{index:02d}", "–", f"{(index + 1) % HOURS_PER_DAY:02d}"]
    line_h = layout.hour_row_h / len(lines)
    for position, line in enumerate(lines):
        top = layout.hour_y0 + position * line_h
        draw_centered_text(draw, line, font, (x0, top, x0 + layout.cell_w, top + line_h))


def render_group_schedule(document: Mapping[str, Any], group: str) -> Image.Image:
    """Render one queue for the first days of the data at 1x scale."""
    layout = _LAYOUT
    preset = document.get("preset") or {}
    fact_data = document["fact"]["data"]
    day_keys = select_days(document)
    n_rows = len(day_keys)

    image = Image.new("RGB", (layout.width, layout.height(n_rows)), BACKGROUND)
    draw = ImageDraw.Draw(image)

    _draw_header(draw, group)
    for index in range(HOURS_PER_DAY):
        _draw_hour_header(draw, index)

    # Date column
    date_font = load_font(_DATE_FONT_SIZE)
    corner = (layout.table_x0, layout.hour_y0, layout.table_x0 + layout.left_col_w, layout.table_y0)
    draw.rectangle(list(corner), fill=HEADER_BG, outline=GRID_COLOR)
    draw_centered_text(draw, "Дата", date_font, corner)

    for row, day_key in enumerate(day_keys):
        y0 = layout.table_y0 + row * layout.cell_h
        label_box = (layout.table_x0, y0, layout.table_x0 + layout.left_col_w, y0 + layout.cell_h)
        draw.rectangle(list(label_box), fill=TABLE_BG, outline=GRID_COLOR)
        draw_centered_text(draw, format_day_month(day_from_key(day_key)), date_font, label_box)

        hours = fact_data[day_key].get(group)
        draw_hour_cells(draw, layout, y0, hours if isinstance(hours, dict) else {})

    draw_grid(draw, layout, n_rows)

    table_y1 = layout.table_y1(n_rows)
    draw_legend(draw, layout, table_y1 + 15, load_font(_LEGEND_FONT_SIZE), preset, _LEGEND_DEFAULTS)

    footer = f"Опубліковано {published_text(document)}"
    footer_font = load_font(_SMALL_FONT_SIZE)
    footer_w, _ = text_size(draw, footer, footer_font)
    draw.text(
        (layout.width - footer_w - layout.spacing, table_y1 + layout.legend_h - 20),
        footer,
        fill=FOOTER_COLOR,
        font=footer_font,
    )
    return image


def generate_group_images(document: Mapping[str, Any], output_dir: Path) -> list[Path]:
    """Render and save one image per queue; returns the written paths."""
    written: list[Path] = []
    for group in list_groups(document):
        logger.info("▶ Генерую для %s…", group)
        path = output_dir / output_filename(group)
        save_scaled(render_group_schedule(document, group), path)
        logger.info("Збережено %s", path)
        written.append(path)
    return written


def main() -> int:
    """CLI: render per-queue images from the newest JSON in ``out/``."""
    log = logging.getLogger(__name__)
    configure_image_logging("gener_im_1_G", DEFAULT_LOG_FILE)
    try:
        json_path = find_latest_json(DEFAULT_OUT_DIR)
    except OSError as error:
        log.error("❌ Помилка при завантаженні JSON: %s", error)
        return 1
    log.info("Використовується JSON: %s", json_path)
    try:
        generate_group_images(load_document(json_path), DEFAULT_IMAGES_DIR)
    except (OSError, ValueError, KeyError) as error:
        log.error("❌ Помилка: %s", error)
        return 1
    log.info("✅ Генерація завершена успішно")
    return 0
