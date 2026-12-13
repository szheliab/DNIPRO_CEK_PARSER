"""Choosing the schedule of a day: base (full) message plus partial updates."""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import NamedTuple

from .constants import DATETIME_FORMAT, FULL_SCHEDULE_THRESHOLD, KYIV_TZ
from .types import ParsedMessage

Schedules = dict[float, list[str]]
Message = ParsedMessage


class Operation(NamedTuple):
    """A change posted in a message (cancellation, prolongation, ...) to replay in order."""

    timestamp: float
    queue: float
    entry: str
    """Encoded change (``MOD:<type>:<value>``); also what makes two operations identical."""
    apply: Callable[[Schedules], None]


def trim_slots(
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


_trim_slots = trim_slots  # former private name, kept for existing imports


def _apply_partial_update(
    merged: Schedules, partial: Message, date: str, logger: logging.Logger
) -> None:
    time_range = partial.get("time_range")
    if time_range:
        logger.info(f"Applying partial update for time range {time_range[0]}-{time_range[1]}")
        for queue_num, update_slots in partial["schedules"].items():
            merged.setdefault(queue_num, [])
            filtered = trim_slots(merged[queue_num], date, time_range, queue_num, logger)
            merged[queue_num] = filtered + update_slots
    else:
        logger.warning("Partial update without time range - applying to full day")
        for queue_num, update_slots in partial["schedules"].items():
            merged[queue_num] = update_slots


def replay(
    schedules: Schedules,
    base_timestamp: float,
    partial_updates: Sequence[Message],
    operations: Sequence[Operation],
    date: str,
    logger: logging.Logger,
) -> None:
    """Apply partial updates and operations posted after the base, in posting order.

    An operation identical to the previous one for the same queue is skipped (the same
    announcement seen twice). A repeat separated by another operation or a partial update
    is a new announcement and is applied.
    """
    last_entry: dict[float, str] = {}

    def partial_action(partial: Message) -> Callable[[], None]:
        def action() -> None:
            last_entry.clear()
            _apply_partial_update(schedules, partial, date, logger)

        return action

    def operation_action(operation: Operation) -> Callable[[], None]:
        def action() -> None:
            if last_entry.get(operation.queue) == operation.entry:
                return
            last_entry[operation.queue] = operation.entry
            operation.apply(schedules)

        return action

    # (timestamp, kind, action); the sort is stable and puts a partial update before an
    # operation of the same timestamp.
    timeline: list[tuple[float, int, Callable[[], None]]] = [
        (partial["timestamp"], 0, partial_action(partial))
        for partial in partial_updates
        if partial["timestamp"] > base_timestamp
    ]
    timeline.extend(
        (operation.timestamp, 1, operation_action(operation))
        for operation in operations
        if operation.timestamp > base_timestamp
    )
    skipped = sum(1 for operation in operations if operation.timestamp <= base_timestamp)
    if skipped:
        logger.info(f"Filtered {skipped} outdated modification(s) for {date}")
    timeline.sort(key=lambda item: (item[0], item[1]))
    for _, _, action in timeline:
        action()


def select_day_schedule(
    date: str,
    messages: list[Message],
    logger: logging.Logger,
    operations: Sequence[Operation] = (),
) -> tuple[Message, str] | None:
    """Pick the message (or base + partial updates) describing ``date``.

    Strategy: the latest FULL message is the base; PARTIAL updates posted after it
    are merged on top (oldest first). Without a full message the latest message is
    used as is.

    ``operations`` (cancellations, prolongations, ...) posted after the base are replayed
    together with the partial updates in posting order, so a later replacement schedule
    is not undone by an older cancellation.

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
        replay(merged, base["timestamp"], partial_updates, operations, date, logger)
        selected: Message = {"timestamp": base["timestamp"], "schedules": merged}
        description = f"base schedule with {len(partial_updates)} partial update(s)"
        return selected, description

    if messages:
        last = messages[-1]
        if not operations:
            return last, "fallback message"
        schedules: Schedules = {q: slots.copy() for q, slots in last["schedules"].items()}
        replay(schedules, last["timestamp"], (), operations, date, logger)
        return {**last, "schedules": schedules}, "fallback message"
    return None
