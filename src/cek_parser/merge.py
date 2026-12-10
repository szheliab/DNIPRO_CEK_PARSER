"""Choosing the schedule of a day: base (full) message plus partial updates."""

from __future__ import annotations

import logging
from datetime import datetime

from .constants import DATETIME_FORMAT, FULL_SCHEDULE_THRESHOLD, KYIV_TZ
from .types import ParsedMessage

Schedules = dict[float, list[str]]
Message = ParsedMessage


def _trim_slots(
    slots: list[str],
    date: str,
    time_range: tuple[str, str],
    queue_num: float,
    logger: logging.Logger,
) -> list[str]:
    """Remove from ``slots`` the part that overlaps ``time_range`` (splitting if needed)."""
    start_time_str, end_time_str = time_range
    update_start_str = start_time_str
    update_end_str = end_time_str if end_time_str != "24:00" else "23:59"
    update_start = datetime.strptime(f"{date} {update_start_str}", DATETIME_FORMAT)
    update_end = datetime.strptime(f"{date} {update_end_str}", DATETIME_FORMAT)

    kept: list[str] = []
    for slot in slots:
        if slot.startswith("MOD:"):
            kept.append(slot)
            continue

        slot_start_str, slot_end_str = slot.split("-")
        if slot_end_str == "24:00":
            slot_end_str = "23:59"
        slot_start = datetime.strptime(f"{date} {slot_start_str}", DATETIME_FORMAT)
        slot_end = datetime.strptime(f"{date} {slot_end_str}", DATETIME_FORMAT)

        if not (slot_start < update_end and slot_end > update_start):
            kept.append(slot)  # no overlap
            continue

        if slot_start >= update_start and slot_end <= update_end:
            logger.debug(
                f"  Removing slot {slot} for queue {queue_num} (fully within update range)"
            )
            continue

        # Part before the update range survives
        if slot_start < update_start:
            new_slot = f"{slot_start_str}-{update_start_str}"
            kept.append(new_slot)
            logger.debug(f"  Trimming slot {slot} to {new_slot} for queue {queue_num}")

        # Part after the update range survives (keeps original "24:00" if present)
        if slot_end > update_end:
            new_slot = f"{update_end_str}-{slot.split('-')[1]}"
            kept.append(new_slot)
            logger.debug(f"  Trimming slot {slot} to {new_slot} for queue {queue_num}")
    return kept


def _apply_partial_update(
    merged: Schedules, partial: Message, date: str, logger: logging.Logger
) -> None:
    time_range = partial.get("time_range")
    if time_range:
        logger.info(f"Applying partial update for time range {time_range[0]}-{time_range[1]}")
        for queue_num, update_slots in partial["schedules"].items():
            merged.setdefault(queue_num, [])
            filtered = _trim_slots(merged[queue_num], date, time_range, queue_num, logger)
            merged[queue_num] = filtered + update_slots
    else:
        logger.warning("Partial update without time range - applying to full day")
        for queue_num, update_slots in partial["schedules"].items():
            merged[queue_num] = update_slots


def select_day_schedule(
    date: str, messages: list[Message], logger: logging.Logger
) -> tuple[Message, str] | None:
    """Pick the message (or base + partial updates) describing ``date``.

    Strategy: the latest FULL message is the base; PARTIAL updates posted after it
    are merged on top (oldest first). Without a full message the latest message is
    used as is.

    Returns:
        ``(message_with_timestamp_and_schedules, description)`` or ``None``.
    """
    messages.sort(key=lambda m: m["timestamp"])  # latest last

    base: Message | None = None
    partial_updates: list[Message] = []
    for msg in reversed(messages):
        is_full = len(msg["schedules"]) >= FULL_SCHEDULE_THRESHOLD
        is_partial = msg.get("is_partial", False)
        if is_full and not is_partial:
            if base is None:
                base = msg
                moment = datetime.fromtimestamp(msg["timestamp"], tz=KYIV_TZ)
                logger.debug(
                    f"Found base schedule: {moment.strftime('%Y-%m-%d %H:%M')}, "
                    f"{len(msg['schedules'])} queues"
                )
        elif is_partial:
            partial_updates.append(msg)
            moment = datetime.fromtimestamp(msg["timestamp"], tz=KYIV_TZ)
            logger.debug(
                f"Found partial update: {moment.strftime('%Y-%m-%d %H:%M')}, "
                f"time range: {msg.get('time_range', 'unknown')}, "
                f"{len(msg['schedules'])} queues"
            )

    if base is not None:
        merged: Schedules = {q: slots.copy() for q, slots in base["schedules"].items()}
        partial_updates.reverse()  # oldest first
        for partial in partial_updates:
            if partial["timestamp"] > base["timestamp"]:
                _apply_partial_update(merged, partial, date, logger)
        selected: Message = {"timestamp": base["timestamp"], "schedules": merged}
        description = f"base schedule with {len(partial_updates)} partial update(s)"
        return selected, description

    if messages:
        return messages[-1], "fallback message"
    return None
