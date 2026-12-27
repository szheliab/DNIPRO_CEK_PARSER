"""Type aliases shared by the parser modules."""

from __future__ import annotations

from typing import Any

Document = dict[str, Any]
"""The ``out/cek.json`` document."""

Modification = tuple[float, str, str]
"""``(queue_number, type, value)``; type: prolong / early_start / additional / cancel."""

TimedModification = tuple[float, str, str, float]
"""A modification plus the timestamp of the message that announced it."""

DaySchedules = dict[str, dict[float, list[str]]]
"""``{"DD.MM.YYYY": {queue_number: ["HH:MM-HH:MM", ...]}}``."""

CustomSchedules = dict[str, tuple[float, dict[int, list[str]]]]
"""``{"DD.MM.YYYY": (message_timestamp, {whole_queue_number: slots})}``."""

ParsedMessage = dict[str, Any]
"""``{timestamp, schedules, is_partial, time_range}`` of one schedule message."""
