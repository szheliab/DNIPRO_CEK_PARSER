"""``PowercutScraper``: ties fetching, parsing, merging and document building together."""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any

import requests

from . import document, modifications_apply, slots
from .constants import (
    ALL_KNOWN_QUEUES,
    DATE_FORMAT,
    FULL_SCHEDULE_THRESHOLD,
    KYIV_TZ,
    LOGGER_NAME,
    MONTHS_UK,
)
from .custom_schedule import is_other_city, parse_custom_schedule
from .http import create_session_with_retries, fetch_page
from .merge import Operation, replay, select_day_schedule
from .modifications_apply import ANNOUNCED_AT, announcement_clock
from .parsing import dates, partial, telegram
from .parsing.modifications import extract_modifications
from .parsing.schedules import extract_all_schedules, extract_queue_numbers
from .timeutils import kyiv_midnight, kyiv_now
from .types import (
    CustomSchedules,
    DaySchedules,
    Document,
    Modification,
    ParsedMessage,
    TimedModification,
)


class PowercutScraper:
    """Scrapes the channel page and turns messages into outage schedules.

    The public methods keep the names of the original single-file implementation.
    """

    FULL_SCHEDULE_THRESHOLD = FULL_SCHEDULE_THRESHOLD
    ALL_KNOWN_QUEUES = ALL_KNOWN_QUEUES

    def __init__(
        self,
        channel_url: str,
        region_id: str = "dnipro",
        start_date: str | None = None,
        end_date: str | None = None,
        logger: logging.Logger | None = None,
        session: requests.Session | None = None,
    ) -> None:
        self.url = channel_url
        self.region_id = region_id
        self.logger = logger or logging.getLogger(LOGGER_NAME)
        self.session = session or create_session_with_retries()
        # date -> (message timestamp, {queue: slots}) for custom schedules
        self.custom_schedules: CustomSchedules = {}
        # Dates built only from modifications (their schedule message is off the page)
        self.orphan_dates: set[str] = set()
        self.months_uk = MONTHS_UK
        # Kyiv year: on New Year's night the runner's UTC clock is still in the old year
        self.current_year = kyiv_now().year

        # Default range: today .. tomorrow
        today = kyiv_midnight()
        tomorrow = today + timedelta(days=1)
        if start_date:
            self.start_date = start_date
        else:
            self.start_date = today.strftime(DATE_FORMAT)
            self.logger.info(f"Using default start_date: {self.start_date} (today)")
        if end_date:
            self.end_date = end_date
        else:
            self.end_date = tomorrow.strftime(DATE_FORMAT)
            self.logger.info(f"Using default end_date: {self.end_date} (tomorrow)")

    # --- message-level parsing (thin wrappers) -------------------------------------

    def is_partial_schedule_update(self, message: str) -> bool:
        return partial.is_partial_schedule_update(message)

    def extract_time_range_from_header(self, message: str) -> tuple[str, str] | None:
        return partial.extract_time_range_from_header(message)

    def extract_queue_numbers(self, text: str) -> list[float]:
        return extract_queue_numbers(text)

    def extract_all_schedules(self, message: str) -> dict[float, list[str]]:
        return extract_all_schedules(message)

    def extract_modifications(self, message: str) -> list[Modification]:
        return extract_modifications(message, self.logger)

    def extract_date(self, message: str, posted: datetime | None = None) -> str | None:
        return dates.extract_date(message, self.current_year, self.logger, posted)

    def extract_message_timestamp(self, message_widget: Any) -> datetime | None:
        return telegram.extract_message_timestamp(message_widget, self.logger)

    def is_message_from_today(self, message_timestamp: datetime, kyiv_tz: Any) -> bool:
        today = datetime.now(kyiv_tz).replace(hour=0, minute=0, second=0, microsecond=0)
        return today <= message_timestamp < today + timedelta(days=1)

    # --- schedule arithmetic ----------------------------------------------------------

    def combine_time_slots(self, date: str, time_slots: list[str]) -> list[str]:
        return slots.combine_time_slots(date, time_slots)

    def modify_time_slots(
        self,
        time_slots: list[str],
        mod_type: str,
        mod_time: str,
        date: str,
        queue_num: float | None = None,
    ) -> list[str]:
        return modifications_apply.modify_time_slots(
            time_slots, mod_type, mod_time, date, queue_num, self.logger
        )

    def apply_modifications(
        self,
        schedules: DaySchedules,
        modifications: dict[str, dict[float, list[str]]],
    ) -> None:
        modifications_apply.apply_modifications(schedules, modifications, self.logger)

    def create_hours_from_schedules(self, time_slots: list[str]) -> dict[str, str]:
        return slots.create_hours_from_schedules(time_slots)

    def create_default_hours(self) -> dict[str, str]:
        return slots.create_default_hours()

    def get_queue_key(self, queue_number: float) -> str:
        return slots.get_queue_key(queue_number)

    # --- document -------------------------------------------------------------------

    def cleanup_old_data(self, data: Document) -> Document:
        return document.cleanup_old_data(data, self.logger)

    def create_json_structure(self) -> Document:
        return document.create_json_structure(self.region_id)

    def get_preset_data(self) -> Document:
        return document.get_preset_data()

    def apply_custom_schedules(self, data: Document) -> None:
        document.apply_custom_schedules(data, getattr(self, "custom_schedules", {}), self.logger)

    def generate_json(
        self, schedules: DaySchedules, existing_data: Document | None = None
    ) -> Document:
        return document.generate_json(
            schedules,
            getattr(self, "custom_schedules", {}),
            self.region_id,
            self.logger,
            existing_data,
            merge_dates=getattr(self, "orphan_dates", set()),
        )

    # --- scraping ---------------------------------------------------------------------

    def _in_date_range(self, date_obj: datetime) -> bool:
        start = (
            datetime.strptime(self.start_date, DATE_FORMAT).replace(tzinfo=KYIV_TZ)
            if self.start_date
            else None
        )
        end = (
            datetime.strptime(self.end_date, DATE_FORMAT).replace(tzinfo=KYIV_TZ)
            if self.end_date
            else None
        )
        if start and date_obj < start:
            return False
        return not (end and date_obj >= end + timedelta(days=1))

    def scrape_messages(self) -> DaySchedules:
        """Scrape the channel and extract schedules for ALL queues.

        Returns:
            ``{"05.12.2025": {1.1: ["07:00-10:00"], 3.1: ["14:00-18:00"]}}``
        """
        self.logger.info(f"Fetching data from {self.url}")
        content = fetch_page(self.session, self.url, self.logger)
        self.logger.debug(f"Received {len(content)} bytes from {self.url}")

        today = kyiv_midnight()
        today_str = today.strftime(DATE_FORMAT)

        messages_by_date: dict[str, list[ParsedMessage]] = {}
        modifications_by_date: dict[str, list[TimedModification]] = {}

        for text, timestamp in telegram.iter_messages(content, self.logger):
            if is_other_city(text):  # e.g. Pavlohrad
                continue

            date = self.extract_date(text, timestamp)
            if not date:  # no date in text: use the post date (or today)
                date = timestamp.strftime(DATE_FORMAT) if timestamp else today_str
            date_obj = datetime.strptime(date, DATE_FORMAT).replace(tzinfo=KYIV_TZ)

            if (self.start_date or self.end_date) and not self._in_date_range(date_obj):
                continue
            if date_obj < today:  # only today and the future
                continue

            self._collect_message(text, timestamp, date, messages_by_date, modifications_by_date)

        operations = self._build_operations(modifications_by_date)
        all_schedules = self._select_schedules(messages_by_date, operations)
        self._apply_orphan_operations(all_schedules, operations)
        self._combine_slots(all_schedules)
        return all_schedules

    def _collect_message(
        self,
        text: str,
        timestamp: datetime | None,
        date: str,
        messages_by_date: dict[str, list[ParsedMessage]],
        modifications_by_date: dict[str, list[TimedModification]],
    ) -> None:
        msg_time = timestamp.timestamp() if timestamp else 0
        self.logger.debug(
            "Processing message posted at: "
            f"{timestamp.strftime('%Y-%m-%d %H:%M:%S %Z') if timestamp else 'Unknown time'} "
            f"for date {date}"
        )

        # Custom schedule (whole-number queues) - a later message replaces an earlier one
        custom = parse_custom_schedule(text)
        if custom:
            prev = self.custom_schedules.get(date)
            if not prev or msg_time >= prev[0]:
                self.custom_schedules[date] = (msg_time, custom)
                self.logger.debug(
                    "Found custom schedule: "
                    f"{timestamp.strftime('%Y-%m-%d %H:%M') if timestamp else 'unknown time'}, "
                    f"date {date}, queues {sorted(custom)}"
                )

        is_partial = self.is_partial_schedule_update(text)
        time_range = self.extract_time_range_from_header(text) if is_partial else None

        schedules_by_queue = self.extract_all_schedules(text)
        if schedules_by_queue:
            messages_by_date.setdefault(date, []).append(
                {
                    "timestamp": msg_time,
                    "schedules": schedules_by_queue,
                    "is_partial": is_partial,
                    "time_range": time_range,
                }
            )

        for queue, mod_type, mod_time in self.extract_modifications(text):
            modifications_by_date.setdefault(date, []).append((queue, mod_type, mod_time, msg_time))

    def _select_schedules(
        self,
        messages_by_date: dict[str, list[ParsedMessage]],
        operations: dict[str, list[Operation]],
    ) -> DaySchedules:
        """Base schedule + partial updates + modifications of each date, in posting order."""
        all_schedules: DaySchedules = {}
        for date, messages in messages_by_date.items():
            selection = select_day_schedule(date, messages, self.logger, operations.get(date, ()))
            if selection is None:
                continue
            chosen, description = selection
            posted = datetime.fromtimestamp(chosen["timestamp"], tz=KYIV_TZ)
            self.logger.info(
                f"Using {description} for {date} "
                f"(posted: {posted.strftime('%Y-%m-%d %H:%M')}, "
                f"{len(chosen['schedules'])} queues)"
            )
            all_schedules[date] = dict(chosen["schedules"])
        return all_schedules

    def _apply_orphan_operations(
        self, all_schedules: DaySchedules, operations: dict[str, list[Operation]]
    ) -> None:
        """Modifications of a date without any schedule message.

        Only an additional outage can add data to such a day; the day is created only then.
        Such a day is merged into the saved document rather than replacing it (see
        ``document.generate_json``): its schedule message has usually scrolled off the page.
        """
        self.orphan_dates.clear()
        for date, day_operations in operations.items():
            if date in all_schedules:
                continue
            day: dict[float, list[str]] = {}
            replay(day, 0, (), day_operations, date, self.logger)
            if day:
                all_schedules[date] = day
                self.orphan_dates.add(date)

    def _combine_slots(self, all_schedules: DaySchedules) -> None:
        for date, queues_schedules in all_schedules.items():
            for queue_num, time_slots in queues_schedules.items():
                if time_slots:
                    combined = self.combine_time_slots(date, time_slots)
                    queues_schedules[queue_num] = combined
                    self.logger.debug(
                        f"Combined schedules for {date}, Queue {queue_num}: {combined}"
                    )

    def _build_operations(
        self, modifications_by_date: dict[str, list[TimedModification]]
    ) -> dict[str, list[Operation]]:
        """Turn parsed modifications into operations, in the order they were posted.

        Cancellations and prolongations are bound to the clock time of their message (see
        ``announcement_clock``). Whether a modification is newer than the base schedule,
        and merging it with partial updates, is decided when the day is assembled.
        """
        result: dict[str, list[Operation]] = {}
        for date, mod_list in modifications_by_date.items():
            operations: list[Operation] = []
            # Slots removed by cancellations, per queue: a repeated cancellation of the
            # same outage must not remove the next one as well
            cancelled: dict[float, list[str]] = {}
            # Stable sort: modifications from the same message keep their order
            for queue_num, mod_type, mod_time, msg_timestamp in sorted(
                mod_list, key=lambda mod: mod[3]
            ):
                if mod_type in ("cancel", "prolong"):
                    # The affected slot depends on when the message was posted. A cancellation
                    # without a window must be posted on its day; one naming its window
                    # ("з 18:00 до 20:00") is unambiguous on any day before or on it.
                    has_window = mod_type == "cancel" and "-" in mod_time
                    posted = (
                        datetime.fromtimestamp(msg_timestamp, tz=KYIV_TZ) if msg_timestamp else None
                    )
                    announced = announcement_clock(
                        date, posted, same_day_only=mod_type == "cancel" and not has_window
                    )
                    if announced is None:
                        self.logger.debug(
                            f"Ignoring {mod_type} for queue {queue_num} on {date}: "
                            "not posted on that day"
                        )
                        continue
                    if mod_type == "prolong":
                        mod_time = f"{mod_time}{ANNOUNCED_AT}{announced}"
                    elif not has_window:
                        mod_time = announced
                entry = f"MOD:{mod_type}:{mod_time}"
                apply = self._operation(date, queue_num, entry, cancelled.setdefault(queue_num, []))
                operations.append(Operation(msg_timestamp, queue_num, entry, apply))
            result[date] = operations
        return result

    def _operation(
        self, date: str, queue_num: float, entry: str, cancelled: list[str]
    ) -> Callable[[dict[float, list[str]]], None]:
        def apply(day: dict[float, list[str]]) -> None:
            if day.get(queue_num):  # slots from partial updates may still be unmerged
                day[queue_num] = self.combine_time_slots(date, day[queue_num])
            modifications_apply.apply_modification(
                day, date, queue_num, entry, self.logger, cancelled=cancelled
            )

        return apply
