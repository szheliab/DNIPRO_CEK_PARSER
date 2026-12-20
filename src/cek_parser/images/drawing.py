"""Low-level drawing primitives shared by the image renderers."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from PIL import Image, ImageDraw, ImageFont

from ..constants import HOURS_PER_DAY
from .config import (
    GRID_COLOR,
    OUTPUT_SCALE,
    TEXT_COLOR,
    Color,
    Layout,
)
from .states import (
    DEFAULT_DESCRIPTIONS,
    LEGEND_STATES,
    split_colors,
    state_color,
    state_description,
)

Font = ImageFont.FreeTypeFont | ImageFont.ImageFont
Box = tuple[float, float, float, float]


def text_size(draw: ImageDraw.ImageDraw, text: str, font: Font) -> tuple[float, float]:
    """Width and height of ``text`` rendered with ``font``."""
    left, top, right, bottom = draw.textbbox((0, 0), text, font=font)
    return right - left, bottom - top


def draw_centered_text(
    draw: ImageDraw.ImageDraw, text: str, font: Font, box: Box, fill: Color = TEXT_COLOR
) -> None:
    """Draw ``text`` centred inside ``box`` = (x0, y0, x1, y1)."""
    x0, y0, x1, y1 = box
    width, height = text_size(draw, text, font)
    draw.text((x0 + (x1 - x0 - width) / 2, y0 + (y1 - y0 - height) / 2), text, fill=fill, font=font)


def hour_neighbours(hours: Mapping[str, str]) -> Iterator[tuple[str, str, str]]:
    """Yield (state, previous_state, next_state) for each of the 24 hours.

    Missing hours and the day's edges count as ``"yes"`` (power available).
    """
    for index in range(HOURS_PER_DAY):
        state = hours.get(str(index + 1), "yes")
        previous = hours.get(str(index), "yes") if index > 0 else "yes"
        following = hours.get(str(index + 2), "yes") if index < HOURS_PER_DAY - 1 else "yes"
        yield state, previous, following


def draw_split_cell(
    draw: ImageDraw.ImageDraw,
    box: tuple[int, int, int, int],
    state: str,
    previous_state: str,
    next_state: str,
) -> None:
    """Draw one hour cell, split in two halves for half-hour outages."""
    x0, y0, x1, y1 = box
    left, right = split_colors(state, previous_state, next_state)
    if left == right:
        draw.rectangle(box, fill=left, outline=GRID_COLOR)
        return
    half = (x1 - x0) // 2
    draw.rectangle([x0, y0, x0 + half, y1], fill=left)
    draw.rectangle([x0 + half, y0, x1, y1], fill=right)
    draw.rectangle(box, outline=GRID_COLOR)


def draw_hour_cells(
    draw: ImageDraw.ImageDraw, layout: Layout, y0: int, hours: Mapping[str, str]
) -> None:
    """Draw the 24 cells of one table row starting at vertical position ``y0``."""
    for index, (state, previous, following) in enumerate(hour_neighbours(hours)):
        x0 = layout.cell_x0(index)
        draw_split_cell(
            draw, (x0, y0, x0 + layout.cell_w, y0 + layout.cell_h), state, previous, following
        )


def draw_grid(draw: ImageDraw.ImageDraw, layout: Layout, n_rows: int) -> None:
    """Draw table grid lines (hour columns include the header row)."""
    table_y1 = layout.table_y1(n_rows)
    for index in range(HOURS_PER_DAY + 1):
        x = layout.cell_x0(index)
        draw.line([(x, layout.hour_y0), (x, table_y1)], fill=GRID_COLOR)
    for row in range(n_rows + 1):
        y = layout.table_y0 + row * layout.cell_h
        draw.line([(layout.table_x0, y), (layout.table_x1, y)], fill=GRID_COLOR)


def draw_legend(
    draw: ImageDraw.ImageDraw,
    layout: Layout,
    y: int,
    font: Font,
    preset: Mapping[str, Any],
    defaults: Mapping[str, str] = DEFAULT_DESCRIPTIONS,
) -> None:
    """Draw the one-line legend (power / no power / possible outage) at ``y``."""
    box = layout.legend_box
    x: float = layout.spacing
    for state in LEGEND_STATES:
        description = state_description(state, preset, defaults)
        text_w, text_h = text_size(draw, description, font)
        draw.rectangle([x, y, x + box, y + box], fill=state_color(state), outline=GRID_COLOR)
        draw.text((x + box + 4, y + (box - text_h) / 2), description, fill=TEXT_COLOR, font=font)
        x += box + layout.legend_text_pad + text_w + 15


def save_scaled(image: Image.Image, path: Path) -> None:
    """Upscale ``image`` by ``OUTPUT_SCALE`` and save it as an optimised PNG."""
    path.parent.mkdir(parents=True, exist_ok=True)
    scaled = image.resize(
        (image.width * OUTPUT_SCALE, image.height * OUTPUT_SCALE), resample=Image.Resampling.LANCZOS
    )
    scaled.save(path, optimize=True)
