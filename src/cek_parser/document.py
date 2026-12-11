"""Building the ``out/cek.json`` document (format is consumed by third parties!)."""

from __future__ import annotations

import logging
import re
from collections.abc import Collection
from datetime import UTC, datetime

from .constants import ALL_KNOWN_QUEUES, DATE_FORMAT, KYIV_TZ
from .custom_schedule import build_custom_hours
from .slots import (
    create_default_hours,
    create_hours_from_schedules,
    get_queue_key,
    merge_hours,
)
from .timeutils import kyiv_midnight, kyiv_now
from .types import CustomSchedules, DaySchedules, Document

UPDATE_FORMAT = "%d.%m.%Y %H:%M"


def utc_iso_now() -> str:
    """Current UTC time as ISO-8601 with a ``Z`` suffix."""
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def get_preset_data() -> Document:
    """Static dictionaries (day names, queue names, state descriptions)."""
    return {
        "days": {
            "1": "Понеділок",
            "2": "Вівторок",
            "3": "Середа",
            "4": "Четвер",
            "5": "П'ятниця",
            "6": "Субота",
            "7": "Неділя",
        },
        "days_mini": {
            "1": "Пн",
            "2": "Вт",
            "3": "Ср",
            "4": "Чт",
            "5": "Пт",
            "6": "Сб",
            "7": "Нд",
        },
        "sch_names": {
            "GPV1.1": "Черга 1.1",
            "GPV1.2": "Черга 1.2",
            "GPV2.1": "Черга 2.1",
            "GPV2.2": "Черга 2.2",
            "GPV3.1": "Черга 3.1",
            "GPV3.2": "Черга 3.2",
            "GPV4.1": "Черга 4.1",
            "GPV4.2": "Черга 4.2",
            "GPV5.1": "Черга 5.1",
            "GPV5.2": "Черга 5.2",
            "GPV6.1": "Черга 6.1",
            "GPV6.2": "Черга 6.2",
        },
        "time_zone": {
            str(i): [f"{i - 1:02d}-{i:02d}", f"{i - 1:02d}:00", f"{i:02d}:00"] for i in range(1, 25)
        },
        "time_type": {
            "yes": "Світло є",
            "maybe": "Можливо відключення",
            "no": "Світла немає",
            "first": "Світла не буде перші 30 хв.",
            "second": "Світла не буде другі 30 хв",
            "mfirst": "Світла можливо не буде перші 30 хв.",
            "msecond": "Світла можливо не буде другі 30 хв",
        },
        "data": {},
        "updateFact": datetime.now().strftime("%d.%m.%Y %H:%M"),
    }


def create_json_structure(region_id: str) -> Document:
    """Empty document following the dnipro.json schema."""
    today_midnight = kyiv_midnight()
    return {
        "regionId": region_id,
        "lastUpdated": utc_iso_now(),
        "fact": {
            "data": {},
            "update": datetime.now().strftime(UPDATE_FORMAT),
            "today": int(today_midnight.timestamp()),
        },
        "preset": get_preset_data(),
        "lastUpdateStatus": {
            "status": "parsed",
            "ok": True,
            "code": 200,
            "message": None,
            "at": utc_iso_now(),
            "attempt": 1,
        },
        "meta": {"schemaVersion": "1.0.0", "contentHash": ""},
        "regionAffiliation": "Дніпро та обл.",
    }


def cleanup_old_data(data: Document, logger: logging.Logger) -> Document:
    """Drop dates before today (Kyiv) from ``fact.data`` and refresh ``fact.today``."""
    try:
        # Get current time in Kyiv timezone
        kyiv_tz = KYIV_TZ
        now_kyiv = datetime.now(kyiv_tz)
        today_midnight_kyiv = now_kyiv.replace(hour=0, minute=0, second=0, microsecond=0)

        # Convert to Unix timestamp for comparison
        today_timestamp = int(today_midnight_kyiv.timestamp())

        logger.info(f"Cleanup: Current Kyiv time: {now_kyiv.strftime('%Y-%m-%d %H:%M:%S %Z')}")
        logger.debug(f"Cleanup: Today midnight timestamp: {today_timestamp}")

        # Get all timestamps from the data
        if "fact" not in data or "data" not in data["fact"]:
            logger.warning("Cleanup: No fact data found in JSON")
            return data

        old_timestamps = list(data["fact"]["data"].keys())

        # Remove timestamps older than today
        removed_count = 0
        for timestamp_str in old_timestamps:
            timestamp = int(timestamp_str)
            if timestamp < today_timestamp:
                del data["fact"]["data"][timestamp_str]
                removed_count += 1
                # Convert timestamp to readable date
                date_obj = datetime.fromtimestamp(timestamp, tz=kyiv_tz)
                logger.debug(f"Cleanup: Removed old data for {date_obj.strftime('%Y-%m-%d')}")

        if removed_count == 0:
            logger.info("Cleanup: No old data to remove")
        else:
            logger.info(f"Cleanup: Removed {removed_count} old date(s)")

        # Update the today field
        data["fact"]["today"] = today_timestamp

        return data

    except Exception as e:
        logger.warning(f"Cleanup failed: {e}")
        return data


def apply_custom_schedules(
    data: Document, custom_schedules: CustomSchedules, logger: logging.Logger
) -> None:
    """Write custom schedules (queues 1, 2, 3) into ``fact.data`` as GPV1, GPV2, ..."""
    # Drop the separate "custom" section used by earlier versions
    data.pop("custom", None)

    for date_str, (_, schedules) in custom_schedules.items():
        ts = int(datetime.strptime(date_str, DATE_FORMAT).replace(tzinfo=KYIV_TZ).timestamp())
        day = data["fact"]["data"].setdefault(str(ts), {})
        # The latest message replaces earlier custom queues for the day
        for key in [k for k in day if re.fullmatch(r"GPV\d+", k)]:
            del day[key]
        for queue, hours in build_custom_hours(schedules, create_hours_from_schedules).items():
            day[f"GPV{queue}"] = hours
            logger.debug(f"Custom schedule for {date_str}, Queue {queue}: {schedules[int(queue)]}")


def generate_json(
    schedules: DaySchedules,
    custom_schedules: CustomSchedules,
    region_id: str,
    logger: logging.Logger,
    existing_data: Document | None = None,
    merge_dates: Collection[str] = (),
) -> Document:
    """Merge ``schedules`` into ``existing_data`` (or a fresh document) for ALL queues.

    Args:
        schedules: ``{"DD.MM.YYYY": {queue_number: [time slots]}}``.
        merge_dates: dates whose schedules hold only additional outages (no schedule
            message on the page): their outages are added to the saved hours of the
            queue instead of replacing them.
    """
    data = existing_data if existing_data else create_json_structure(region_id)
    data = cleanup_old_data(data, logger)

    checked_at = utc_iso_now()
    data["lastUpdated"] = checked_at

    all_queues: set[float] = set()
    for date_schedules in schedules.values():
        all_queues.update(date_schedules.keys())
    logger.debug(f"Processing schedules for queues: {sorted(all_queues)}")

    for date_str, queues_schedules in schedules.items():
        date_obj = datetime.strptime(date_str, DATE_FORMAT).replace(tzinfo=KYIV_TZ)
        timestamp_key = str(int(date_obj.timestamp()))  # midnight Kyiv time
        day = data["fact"]["data"].setdefault(timestamp_key, {})

        for queue_number, time_slots in queues_schedules.items():
            queue_key = get_queue_key(queue_number)
            hours = create_hours_from_schedules(time_slots)
            if date_str in merge_dates and queue_key in day:
                hours = merge_hours(day[queue_key], hours)
                logger.info(
                    f"Added outages to the saved schedule of {queue_key} on {date_str} "
                    "(its schedule message is no longer on the page)"
                )
            day[queue_key] = hours

        # Queues without any outage that day: all hours "yes"
        for queue_key in ALL_KNOWN_QUEUES:
            if queue_key not in day:
                day[queue_key] = create_default_hours()
                logger.debug(
                    f"Added empty schedule (all 'yes') for missing queue {queue_key} on {date_str}"
                )

    apply_custom_schedules(data, custom_schedules, logger)

    now = kyiv_now()
    data["fact"]["today"] = int(kyiv_midnight(now).timestamp())
    data["fact"]["update"] = now.strftime(UPDATE_FORMAT)
    data["lastUpdateStatus"]["at"] = checked_at
    return data
