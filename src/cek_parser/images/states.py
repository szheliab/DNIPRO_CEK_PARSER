"""Mapping of hour states to colours, descriptions and split-cell fills."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .config import (
    AVAILABLE_COLOR,
    OUTAGE_COLOR,
    POSSIBLE_COLOR,
    Color,
)

STATE_COLORS: dict[str, Color] = {
    "yes": AVAILABLE_COLOR,
    "no": OUTAGE_COLOR,
    "maybe": POSSIBLE_COLOR,
    "first": OUTAGE_COLOR,
    "second": OUTAGE_COLOR,
    "mfirst": POSSIBLE_COLOR,
    "msecond": POSSIBLE_COLOR,
}

DEFAULT_DESCRIPTIONS: dict[str, str] = {
    "yes": "Світло є",
    "no": "Світла немає",
    "maybe": "Можливе відключення",
    "first": "Світла не буде перші 30 хв.",
    "second": "Світла не буде другі 30 хв.",
    "mfirst": "Світла можливо не буде перші 30 хв.",
    "msecond": "Світла можливо не буде другі 30 хв.",
}

LEGEND_STATES = ("yes", "no", "maybe")

# Colour of the *right* half of a "first"/"mfirst" cell, by the next hour's state.
_RIGHT_HALF: dict[str, dict[str, Color]] = {
    "first": {
        "no": OUTAGE_COLOR,
        "maybe": POSSIBLE_COLOR,
        "first": OUTAGE_COLOR,
        "mfirst": POSSIBLE_COLOR,
    },
    "mfirst": {
        "no": OUTAGE_COLOR,
        "maybe": POSSIBLE_COLOR,
        "first": OUTAGE_COLOR,
        "mfirst": OUTAGE_COLOR,
        "second": OUTAGE_COLOR,
        "msecond": OUTAGE_COLOR,
    },
}

# Colour of the *left* half of a "second"/"msecond" cell, by the previous hour's state.
_LEFT_HALF: dict[str, dict[str, Color]] = {
    "second": {
        "no": OUTAGE_COLOR,
        "maybe": POSSIBLE_COLOR,
        "second": OUTAGE_COLOR,
        "msecond": POSSIBLE_COLOR,
    },
    "msecond": {
        "no": OUTAGE_COLOR,
        "maybe": POSSIBLE_COLOR,
        "second": OUTAGE_COLOR,
        "msecond": OUTAGE_COLOR,
        "first": OUTAGE_COLOR,
        "mfirst": OUTAGE_COLOR,
    },
}


def state_color(state: str) -> Color:
    """Legend / solid colour of ``state`` (power available if unknown)."""
    return STATE_COLORS.get(state, AVAILABLE_COLOR)


def state_description(
    state: str,
    preset: Mapping[str, Any],
    defaults: Mapping[str, str] = DEFAULT_DESCRIPTIONS,
) -> str:
    """Human-readable description, preferring the document's own ``preset``."""
    time_type = preset.get("time_type", {})
    description: str = time_type.get(state, defaults.get(state, "Невідомий стан"))
    return description


def split_colors(state: str, prev_state: str, next_state: str) -> tuple[Color, Color]:
    """Colours of the (left, right) halves of an hour cell.

    Whole-hour states fill both halves; half-hour states colour one half by
    their own state and the other by the neighbouring hour's state.
    """
    if state in ("no", "maybe", "yes"):
        color = STATE_COLORS[state]
        return color, color
    if state in _RIGHT_HALF:
        left = OUTAGE_COLOR if state == "first" else POSSIBLE_COLOR
        return left, _RIGHT_HALF[state].get(next_state, AVAILABLE_COLOR)
    if state in _LEFT_HALF:
        right = OUTAGE_COLOR if state == "second" else POSSIBLE_COLOR
        return _LEFT_HALF[state].get(prev_state, AVAILABLE_COLOR), right
    return AVAILABLE_COLOR, AVAILABLE_COLOR
