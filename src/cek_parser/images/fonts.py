"""Font discovery with graceful fallback."""

from __future__ import annotations

import logging
import os
from collections.abc import Iterator
from functools import cache
from pathlib import Path

from PIL import ImageFont

logger = logging.getLogger(__name__)

FONT_ENV_VAR = "CEK_FONT_PATH"
BOLD_FONT_ENV_VAR = "CEK_FONT_BOLD_PATH"

_REGULAR_CANDIDATES = (
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/System/Library/Fonts/Supplemental/Arial.ttf",
    "C:/Windows/Fonts/arial.ttf",
)
_BOLD_CANDIDATES = (
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/System/Library/Fonts/Supplemental/Arial Bold.ttf",
    "C:/Windows/Fonts/arialbd.ttf",
)


def _candidates(bold: bool) -> Iterator[str]:
    override = os.environ.get(BOLD_FONT_ENV_VAR if bold else FONT_ENV_VAR)
    if override:
        yield override
    yield from _BOLD_CANDIDATES if bold else _REGULAR_CANDIDATES


@cache
def load_font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    """Load a Cyrillic-capable TrueType font, or Pillow's default font as a last resort.

    Set ``CEK_FONT_PATH`` / ``CEK_FONT_BOLD_PATH`` to use a specific font file.
    """
    for candidate in _candidates(bold):
        if Path(candidate).is_file():
            try:
                return ImageFont.truetype(candidate, size=size)
            except OSError as error:
                logger.warning("Cannot load font %s: %s", candidate, error)
    logger.warning("No TrueType font found; using Pillow's default font (Cyrillic may be missing)")
    return ImageFont.load_default(size=size)
