"""Time-slot arithmetic and conversion of slots into per-hour states."""

from __future__ import annotations

from datetime import datetime

from .constants import DATETIME_FORMAT


def _slot_bounds(date: str, slot: str) -> tuple[datetime, datetime]:
    start_time, end_time = slot.split("-")
    if end_time == "24:00":
        end_time = "23:59"
    return (
        datetime.strptime(f"{date} {start_time}", DATETIME_FORMAT),
        datetime.strptime(f"{date} {end_time}", DATETIME_FORMAT),
    )


def combine_time_slots(date: str, time_slots: list[str]) -> list[str]:
    """Merge overlapping or contiguous slots; ``MOD:`` entries are dropped."""
    regular = [slot for slot in time_slots if not slot.startswith("MOD:")]
    if not regular:
        return []

    slots = sorted(_slot_bounds(date, slot) for slot in regular)
    merged = []
    current_start, current_end = slots[0]
    for start, end in slots[1:]:
        if start <= current_end:
            current_end = max(current_end, end)
        else:
            merged.append((current_start, current_end))
            current_start, current_end = start, end
    merged.append((current_start, current_end))

    return [f"{s.strftime('%H:%M')}-{e.strftime('%H:%M')}" for s, e in merged]


def get_queue_key(queue_number: float) -> str:
    """``3.1`` -> ``"GPV3.1"``; a whole number ``3`` -> ``"GPV3.1"``."""
    if queue_number == int(queue_number):
        return f"GPV{int(queue_number)}.1"
    parts = str(queue_number).split(".")
    return f"GPV{parts[0]}.{parts[1]}"


def create_default_hours() -> dict[str, str]:
    """All 24 hours set to ``"yes"`` (power available)."""
    return {str(i): "yes" for i in range(1, 25)}


# Outage in the (first, second) half of an hour, for the definite states
_HALVES = {
    "yes": (False, False),
    "first": (True, False),
    "second": (False, True),
    "no": (True, True),
}
_STATE_OF_HALVES = {halves: state for state, halves in _HALVES.items()}


def merge_hours(existing: dict[str, str], added: dict[str, str]) -> dict[str, str]:
    """Per-hour union of two outage schedules (an outage in either one is kept).

    States other than ``yes/no/first/second`` (e.g. ``maybe``) are kept unless the
    other schedule has a definite outage in that hour.
    """
    merged = dict(existing)
    for hour, state in added.items():
        old = merged.get(hour, "yes")
        if old in _HALVES and state in _HALVES:
            first = _HALVES[old][0] or _HALVES[state][0]
            second = _HALVES[old][1] or _HALVES[state][1]
            merged[hour] = _STATE_OF_HALVES[(first, second)]
        elif state in _HALVES:  # definite outage over e.g. "maybe"
            if state != "yes":
                merged[hour] = state
        elif old == "yes":  # e.g. "maybe" over no outage
            merged[hour] = state
    return merged


def create_hours_from_schedules(time_slots: list[str]) -> dict[str, str]:
    """Per-hour states (keys ``"1".."24"``) for slots like ``["07:00-10:00"]``.

    Values: ``yes``, ``no``, ``first`` (first 30 min) or ``second`` (second 30 min).
    """
    # Start with all hours having power
    hours = create_default_hours()

    # Mark outage hours
    for slot in time_slots:
        start_time, end_time = slot.split("-")
        start_hour = int(start_time.split(":")[0])
        start_min = int(start_time.split(":")[1])
        end_hour = int(end_time.split(":")[0])
        end_min = int(end_time.split(":")[1])

        # Convert to decimal hours for easier calculation
        outage_start = start_hour + (start_min / 60.0)
        outage_end = end_hour + (end_min / 60.0)

        # Process each hour
        for hour in range(24):
            # Hour N in the JSON represents the time from N:00 to (N+1):00
            # But hour index in loop is 0-23, so hour_start = hour, hour_end = hour + 1
            hour_start = float(hour)
            hour_end = float(hour + 1)
            hour_mid = hour + 0.5

            # Skip if no overlap
            if outage_end <= hour_start or outage_start >= hour_end:
                continue

            # Calculate overlap
            overlap_start = max(outage_start, hour_start)
            overlap_end = min(outage_end, hour_end)
            overlap_duration = overlap_end - overlap_start

            # Determine the status based on overlap
            if overlap_duration >= 1.0:
                # Full hour outage
                hours[str(hour + 1)] = "no"
            elif overlap_duration > 0:
                # Partial hour outage
                # Check if outage is in first half or second half
                if overlap_start < hour_mid and overlap_end <= hour_mid:
                    # Outage only in first half (00-30 minutes)
                    if hours[str(hour + 1)] == "yes":
                        hours[str(hour + 1)] = "first"
                    elif hours[str(hour + 1)] == "second":
                        hours[str(hour + 1)] = "no"  # Both halves affected
                elif overlap_start >= hour_mid and overlap_end > hour_mid:
                    # Outage only in second half (30-60 minutes)
                    if hours[str(hour + 1)] == "yes":
                        hours[str(hour + 1)] = "second"
                    elif hours[str(hour + 1)] == "first":
                        hours[str(hour + 1)] = "no"  # Both halves affected
                else:
                    # Outage spans both halves or is ambiguous - mark as full outage
                    hours[str(hour + 1)] = "no"

    return hours
