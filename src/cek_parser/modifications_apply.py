"""Applying parsed modifications (``MOD:<type>:<value>``) to day schedules."""

from __future__ import annotations

import logging
from datetime import datetime

from .constants import DATE_FORMAT, EARLY_START_MAX_GAP, KYIV_TZ
from .merge import trim_slots
from .slots import combine_time_slots
from .timeutils import parse_slot_time
from .types import DaySchedules

Schedules = DaySchedules


ANNOUNCED_AT = "@"
"""Separates a prolongation's new end from the time it was announced: ``13:00@11:50``."""

BEFORE_DAY = "before"
"""Announcement "time" of a message posted before the day it refers to (or at an unknown time).

There is no slot "in progress" then; a prolongation falls back to the latest slot that
starts before its new end.
"""


def announcement_clock(
    date: str, posted: datetime | None, *, same_day_only: bool = False
) -> str | None:
    """Clock time (``HH:MM``) on ``date`` at which a modification was announced.

    The slot to cancel or prolong is chosen relative to the message, not to the moment
    the scraper runs (it re-reads the channel every few minutes, so a run-time choice
    drifts to later slots as the day goes on). A message posted before ``date``
    refers to the start of the day; one posted after ``date`` is ignored (``None``).
    A message posted before ``date``, or at an unknown time, gives ``BEFORE_DAY``; one
    posted after ``date`` is ignored (``None``).

    With ``same_day_only`` (used for cancellations) only a message posted on ``date``
    itself counts: a cancellation posted on another day, or with an unknown post time,
    returns ``None`` so it cannot remove an outage of a day it was not announced for.
    """
    schedule_day = datetime.strptime(date, DATE_FORMAT).date()
    if same_day_only and (posted is None or posted.astimezone(KYIV_TZ).date() != schedule_day):
        return None
    if posted is None:
        return BEFORE_DAY
    posted_day = posted.astimezone(KYIV_TZ).date()
    if posted_day < schedule_day:
        return BEFORE_DAY
    if posted_day > schedule_day:
        return None
    return posted.astimezone(KYIV_TZ).strftime("%H:%M")


def _find_current_slot(time_slots: list[str], date: str, clock_str: str) -> int | None:
    """Index of the slot that is ongoing at ``clock_str`` or - failing that - starts next.

    An ordinary slot ends exclusively: at 10:00 the ``08:00-10:00`` slot is over. A slot
    running to the end of the day (``...-24:00`` / ``...-23:59``) still counts at its end.
    """
    clock = parse_slot_time(date, clock_str)
    upcoming: tuple[datetime, int] | None = None
    for idx, slot in enumerate(time_slots):
        start_str, end_str = slot.split("-")
        start = parse_slot_time(date, start_str)
        ends_at_midnight = end_str in ("23:59", "24:00")
        end = parse_slot_time(date, "23:59" if end_str == "24:00" else end_str)
        if start <= clock and (clock < end or (ends_at_midnight and clock == end)):
            return idx
        if start > clock and (upcoming is None or start < upcoming[0]):
            upcoming = (start, idx)
    return upcoming[1] if upcoming else None


def modify_time_slots(
    time_slots: list[str],
    mod_type: str,
    mod_time: str,
    date: str,
    queue_num: float | None,
    logger: logging.Logger,
    now: datetime | None = None,
    cancelled: list[str] | None = None,
) -> list[str]:
    """Return ``time_slots`` changed by a ``prolong``, ``early_start`` or ``cancel``.

    ``mod_time`` is the new end (prolong), the new start (early_start) or, for cancel,
    the clock time the cancellation was announced (see ``announcement_clock``).
    A prolongation may carry its announcement time as ``"13:00@11:50"``; it then extends
    the slot in progress (or ended within 2 h) at that time; announced ``BEFORE_DAY`` it
    extends the latest slot that starts before the new end. Without an announcement time,
    ``now`` (Kyiv time, default: current time) is used.

    A cancellation is either a clock time (the slot in progress then, or the next one) or
    an explicit window ``"18:00-20:00"`` (exactly that part is removed). ``cancelled``
    collects the slots removed by clock-time cancellations of this queue; a later
    cancellation whose slot is already among them changes nothing (a repeated
    announcement must not remove the next outage too).
    """
    if not time_slots:
        if mod_type == "early_start":
            logger.warning(
                f"Cannot apply early start for queue {queue_num} on {date}: no existing time slots"
            )
        return time_slots

    now = now or datetime.now(KYIV_TZ)
    current_time = now.replace(tzinfo=None)  # slots are naive Kyiv wall-clock times
    queue_str = f" for queue {queue_num}" if queue_num else ""

    if mod_type == "prolong":
        announced = None
        if ANNOUNCED_AT in mod_time:
            mod_time, announced = mod_time.split(ANNOUNCED_AT, 1)
            if announced != BEFORE_DAY:
                current_time = parse_slot_time(date, announced)
        # Find which slot to prolong
        # Strategy: the slot that is ongoing or the one that ended most recently
        slot_to_modify = None

        # Announced before the day: nothing is in progress yet, use the fallback below
        for idx, slot in enumerate(time_slots if announced != BEFORE_DAY else []):
            start_time_str, end_time_str = slot.split("-")
            try:
                slot_start = datetime.strptime(f"{date} {start_time_str}", "%d.%m.%Y %H:%M")
                slot_end = datetime.strptime(f"{date} {end_time_str}", "%d.%m.%Y %H:%M")

                # Check if this slot is currently ongoing
                if slot_start <= current_time <= slot_end:
                    slot_to_modify = idx
                    break

                # Check if this slot just ended (within last 2 hours) - might be getting extended
                elif current_time > slot_end and (current_time - slot_end).total_seconds() < 7200:
                    slot_to_modify = idx
            except (ValueError, TypeError, KeyError) as e:
                logger.warning(f"Failed to parse time slot '{slot}' for date '{date}': {e}")
                continue

        # A prolongation can only extend a slot that starts before the new end
        new_end = parse_slot_time(date, "23:59" if mod_time == "24:00" else mod_time)

        def starts_before_new_end(idx: int) -> bool:
            return parse_slot_time(date, time_slots[idx].split("-")[0]) < new_end

        if slot_to_modify is not None and not starts_before_new_end(slot_to_modify):
            slot_to_modify = None

        # Fallback (no suitable slot in progress or recently ended): the latest slot that
        # starts before the new end
        if slot_to_modify is None:
            candidates = [i for i in range(len(time_slots)) if starts_before_new_end(i)]
            if not candidates:
                logger.warning(
                    f"Cannot apply prolongation to {mod_time}{queue_str} on {date}: "
                    "no slot starts before that time"
                )
                return time_slots
            slot_to_modify = candidates[-1]
            logger.info(
                f"Prolong fallback: No ongoing or recent slot found{queue_str}. "
                f"Extending slot {time_slots[slot_to_modify]} to {mod_time}."
            )

        # Modify the identified slot
        modified = time_slots.copy()
        start_time = modified[slot_to_modify].split("-")[0]
        modified[slot_to_modify] = f"{start_time}-{mod_time}"

        logger.debug(
            f"  Prolonging slot {slot_to_modify + 1} of {len(time_slots)}{queue_str}: "
            f"{time_slots[slot_to_modify]} → {modified[slot_to_modify]}"
        )

    elif mod_type == "early_start":
        # Find which slot to start earlier
        slot_to_modify = None
        nearest_start = None
        early_start_time = datetime.strptime(f"{date} {mod_time}", "%d.%m.%Y %H:%M")

        for idx, slot in enumerate(time_slots):
            start_time_str, _ = slot.split("-")
            try:
                slot_start = datetime.strptime(f"{date} {start_time_str}", "%d.%m.%Y %H:%M")

                if slot_start >= early_start_time and (
                    nearest_start is None or slot_start < nearest_start
                ):
                    slot_to_modify = idx
                    nearest_start = slot_start
            except (ValueError, TypeError) as e:
                logger.warning(f"Failed to parse slot start time: {e}")
                continue

        if slot_to_modify is None:
            logger.warning(
                f"Cannot apply early start at {mod_time}{queue_str}: "
                "no slot starts at or after that time"
            )
            return time_slots

        assert nearest_start is not None
        if nearest_start - early_start_time > EARLY_START_MAX_GAP:
            logger.warning(
                f"Ignoring early start at {mod_time}{queue_str} on {date}: the nearest slot "
                f"{time_slots[slot_to_modify]} starts too far after it (more than "
                f"{EARLY_START_MAX_GAP}); the announcement has no end time"
            )
            return time_slots

        # Modify the identified slot
        modified = time_slots.copy()
        end_time = modified[slot_to_modify].split("-")[1]
        modified[slot_to_modify] = f"{mod_time}-{end_time}"

        logger.debug(
            f"  Early start for slot {slot_to_modify + 1} of {len(time_slots)}{queue_str}: "
            f"{time_slots[slot_to_modify]} → {modified[slot_to_modify]}"
        )

    elif mod_type == "cancel" and "-" in mod_time:
        # Explicit window: remove exactly that part of the outages
        window_start, window_end = mod_time.split("-")
        modified = trim_slots(
            time_slots, date, (window_start, window_end), queue_num or 0.0, logger
        )
        if combine_time_slots(date, modified) == combine_time_slots(date, time_slots):
            logger.warning(
                f"Cannot apply cancellation of {mod_time}{queue_str} on {date}: "
                "no outage in that window"
            )
        else:
            logger.debug(f"  Cancelled {mod_time}{queue_str}")

    elif mod_type == "cancel":
        # Cancel the slot in progress when the message was posted or, failing that, the next
        # one. Slots already cancelled still count, so a repeated cancellation finds the
        # slot it was about and does not move on to the next outage.
        already = [slot for slot in (cancelled or []) if slot not in time_slots]
        pool = time_slots + already
        target = _find_current_slot(pool, date, mod_time)
        if target is None:
            logger.warning(
                f"Cannot apply cancellation at {mod_time}{queue_str} on {date}: "
                "no current or upcoming slot"
            )
            return time_slots
        if target >= len(time_slots):
            logger.info(
                f"Cancellation at {mod_time}{queue_str} on {date}: "
                f"slot {pool[target]} is already cancelled"
            )
            return time_slots
        modified = time_slots.copy()
        removed = modified.pop(target)
        if cancelled is not None:
            cancelled.append(removed)
        logger.debug(f"  Cancelled slot {removed}{queue_str}")

    else:
        modified = time_slots

    # Recombine slots in case modification created overlap
    return combine_time_slots(date, modified)


def apply_modification(
    day: dict[float, list[str]],
    date: str,
    queue_num: float,
    mod: str,
    logger: logging.Logger,
    cancelled: list[str] | None = None,
) -> None:
    """Apply one ``MOD:<type>:<data>`` modification to the schedule ``day`` in place.

    ``cancelled``: slots of this queue removed by earlier cancellations (see
    ``modify_time_slots``); updated in place.
    """
    parts = mod.split(":", 2)  # "MOD:prolong:13:00" -> 3 parts
    if len(parts) < 3:
        return
    mod_type, mod_data = parts[1], parts[2]

    if mod_type == "additional":
        # A new outage slot (data is "HH:MM-HH:MM")
        day.setdefault(queue_num, []).append(mod_data)
        day[queue_num] = combine_time_slots(date, day[queue_num])
        logger.info(f"Added additional outage {mod_data} to queue {queue_num} on {date}")
    elif queue_num in day:
        modified = modify_time_slots(
            day[queue_num], mod_type, mod_data, date, queue_num, logger, cancelled=cancelled
        )
        day[queue_num] = modified
        logger.info(f"Applied {mod_type} modification to queue {queue_num} on {date}: {modified}")
    elif mod_type == "early_start":
        logger.warning(
            f"Cannot apply early start for queue {queue_num} on {date}: no existing schedule"
        )


def apply_modifications(
    schedules: Schedules,
    modifications: dict[str, dict[float, list[str]]],
    logger: logging.Logger,
) -> None:
    """Apply ``MOD:<type>:<data>`` modifications to ``schedules`` in place.

    A day that has no schedule yet is created only when a modification actually adds
    outage data to it (an ``additional`` slot). Ignored or non-additive modifications
    must not create an empty day, which would be published as "no outages" for every queue.
    """
    for date, queue_mods in modifications.items():
        day = schedules.get(date, {})
        for queue_num, mod_list in queue_mods.items():
            cancelled: list[str] = []
            for mod in mod_list:
                apply_modification(day, date, queue_num, mod, logger, cancelled=cancelled)
        if day and date not in schedules:
            schedules[date] = day
