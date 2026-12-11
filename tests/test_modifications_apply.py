"""Applying prolongations, early starts, additional outages and cancellations."""

from __future__ import annotations

from datetime import datetime

import pytest

from cek_parser.constants import KYIV_TZ
from cek_parser.modifications_apply import (
    BEFORE_DAY,
    announcement_clock,
    apply_modifications,
    modify_time_slots,
)

from .helpers import LOGGER

DATE = "10.12.2026"


def at(clock: str, date: str = DATE) -> datetime:
    return datetime.strptime(f"{date} {clock}", "%d.%m.%Y %H:%M").replace(tzinfo=KYIV_TZ)


class TestCancel:
    def test_cancels_slot_in_progress_when_posted(self) -> None:
        slots = ["02:00-05:00", "12:00-16:00", "20:00-24:00"]
        result = modify_time_slots(slots, "cancel", "13:30", DATE, 1.1, LOGGER)
        # recombine turns 24:00 into 23:59
        assert result == ["02:00-05:00", "20:00-23:59"]

    def test_cancels_next_slot_when_none_in_progress(self) -> None:
        slots = ["02:00-05:00", "12:00-16:00", "20:00-24:00"]
        result = modify_time_slots(slots, "cancel", "17:00", DATE, 1.1, LOGGER)
        assert result == ["02:00-05:00", "12:00-16:00"]

    def test_result_does_not_depend_on_when_the_scraper_runs(self) -> None:
        slots = ["12:00-16:00", "20:00-24:00"]
        for now in (at("12:30"), at("17:00"), at("23:00")):
            result = modify_time_slots(slots, "cancel", "12:10", DATE, 1.1, LOGGER, now=now)
            assert result == ["20:00-23:59"]

    def test_nothing_to_cancel_after_last_slot(self, caplog: pytest.LogCaptureFixture) -> None:
        slots = ["02:00-05:00"]
        with caplog.at_level("WARNING"):
            result = modify_time_slots(slots, "cancel", "23:00", DATE, 1.1, LOGGER)
        assert result == slots
        assert "Cannot apply cancellation" in caplog.text

    def test_cancelling_the_only_slot_leaves_queue_without_outage(self) -> None:
        schedules = {DATE: {1.1: ["12:00-16:00"], 2.1: ["12:00-16:00"]}}
        apply_modifications(schedules, {DATE: {1.1: ["MOD:cancel:13:00"]}}, LOGGER)
        assert schedules[DATE][1.1] == []
        assert schedules[DATE][2.1] == ["12:00-16:00"]


class TestAnnouncementClock:
    def test_posted_on_the_day(self) -> None:
        assert announcement_clock(DATE, at("12:10")) == "12:10"

    def test_posted_the_day_before_has_no_clock_time(self) -> None:
        assert announcement_clock(DATE, at("22:00", "09.12.2026")) == BEFORE_DAY

    def test_unpadded_date_key(self) -> None:
        posted = at("12:10", "05.12.2026")
        assert announcement_clock("5.12.2026", posted) == "12:10"

    def test_posted_after_the_day_is_ignored(self) -> None:
        assert announcement_clock(DATE, at("01:00", "11.12.2026")) is None

    def test_unknown_post_time(self) -> None:
        assert announcement_clock(DATE, None) == BEFORE_DAY


class TestProlongAndEarlyStart:
    def test_prolongs_slot_in_progress(self) -> None:
        slots = ["08:00-10:00", "14:00-16:00"]
        result = modify_time_slots(slots, "prolong", "12:00", DATE, 2.1, LOGGER, now=at("09:00"))
        assert result == ["08:00-12:00", "14:00-16:00"]

    def test_prolongs_last_slot_as_fallback(self) -> None:
        slots = ["08:00-10:00", "14:00-16:00"]
        result = modify_time_slots(slots, "prolong", "18:00", DATE, 2.1, LOGGER, now=at("04:00"))
        assert result == ["08:00-10:00", "14:00-18:00"]

    def test_uses_kyiv_clock_not_system_clock(self) -> None:
        """A slot that ended 30 min ago (Kyiv) is the one being prolonged."""
        slots = ["08:00-10:00", "14:00-16:00"]
        result = modify_time_slots(slots, "prolong", "11:00", DATE, 2.1, LOGGER, now=at("10:30"))
        assert result == ["08:00-11:00", "14:00-16:00"]

    def test_announced_prolong_ignores_the_run_time(self) -> None:
        """Posted at 11:50 during 08:00-12:00: that slot is extended, whenever we run."""
        slots = ["08:00-12:00", "18:00-20:00"]
        for now in (at("12:00"), at("15:00"), at("21:00")):
            result = modify_time_slots(slots, "prolong", "13:00@11:50", DATE, 2.1, LOGGER, now=now)
            assert result == ["08:00-13:00", "18:00-20:00"]

    def test_fallback_never_creates_an_inverted_slot(self) -> None:
        """Old behaviour turned 20:00-24:00 into 20:00-18:00."""
        slots = ["11:30-14:00", "20:00-23:59"]
        result = modify_time_slots(slots, "prolong", "18:00@17:00", DATE, 6.1, LOGGER)
        assert result == ["11:30-18:00", "20:00-23:59"]

    def test_prolong_before_every_slot_is_ignored(self, caplog: pytest.LogCaptureFixture) -> None:
        slots = ["20:00-22:00"]
        with caplog.at_level("WARNING"):
            result = modify_time_slots(slots, "prolong", "10:00@09:00", DATE, 6.1, LOGGER)
        assert result == slots
        assert "Cannot apply prolongation" in caplog.text

    def test_announced_prolong_extends_slot_that_just_ended(self) -> None:
        slots = ["08:00-12:00", "18:00-20:00"]
        result = modify_time_slots(slots, "prolong", "14:00@12:30", DATE, 2.1, LOGGER)
        assert result == ["08:00-14:00", "18:00-20:00"]

    def test_early_start_moves_nearest_upcoming_slot(self) -> None:
        slots = ["08:00-10:00", "14:00-16:00"]
        result = modify_time_slots(
            slots, "early_start", "13:00", DATE, 2.1, LOGGER, now=at("09:00")
        )
        assert result == ["08:00-10:00", "13:00-16:00"]


class TestApplyModifications:
    def test_additional_slot_is_added_and_merged(self) -> None:
        schedules = {DATE: {1.1: ["08:00-10:00"]}}
        apply_modifications(schedules, {DATE: {1.1: ["MOD:additional:10:00-12:00"]}}, LOGGER)
        assert schedules[DATE][1.1] == ["08:00-12:00"]

    def test_additional_slot_creates_missing_queue(self) -> None:
        schedules: dict[str, dict[float, list[str]]] = {}
        apply_modifications(schedules, {DATE: {5.1: ["MOD:additional:00:00-05:00"]}}, LOGGER)
        assert schedules == {DATE: {5.1: ["00:00-05:00"]}}

    def test_early_start_without_queue_warns(self, caplog: pytest.LogCaptureFixture) -> None:
        schedules: dict[str, dict[float, list[str]]] = {DATE: {}}
        with caplog.at_level("WARNING"):
            apply_modifications(schedules, {DATE: {2.1: ["MOD:early_start:10:40"]}}, LOGGER)
        assert "no existing schedule" in caplog.text


class TestCancelBoundaries:
    def test_ordinary_slot_ends_exclusively(self) -> None:
        """Cancelling at 10:00 must not remove the 08:00-10:00 slot that just ended."""
        slots = ["08:00-10:00", "18:00-20:00"]
        result = modify_time_slots(slots, "cancel", "10:00", DATE, 1.1, LOGGER)
        assert result == ["08:00-10:00"]

    def test_slot_ending_at_midnight_still_counts_at_its_end(self) -> None:
        slots = ["20:00-24:00"]
        result = modify_time_slots(slots, "cancel", "23:59", DATE, 1.1, LOGGER)
        assert result == []


class TestCancelSameDay:
    def test_cancel_posted_on_another_day_is_ignored(self) -> None:
        posted = at("12:00", date="09.12.2026")  # the day before DATE
        assert announcement_clock(DATE, posted, same_day_only=True) is None

    def test_cancel_with_unknown_post_time_is_ignored(self) -> None:
        assert announcement_clock(DATE, None, same_day_only=True) is None

    def test_cancel_posted_on_the_day_keeps_its_clock(self) -> None:
        assert announcement_clock(DATE, at("12:10"), same_day_only=True) == "12:10"

    def test_prolong_posted_before_the_day_has_no_clock_time(self) -> None:
        posted = at("12:00", date="09.12.2026")
        assert announcement_clock(DATE, posted) == BEFORE_DAY


class TestNoPhantomDays:
    def test_ignored_modifications_do_not_create_a_day(self) -> None:
        schedules: dict = {}  # type: ignore[type-arg]
        mods = {DATE: {1.1: ["MOD:cancel:10:00", "MOD:prolong:13:00@10:00"]}}
        apply_modifications(schedules, mods, LOGGER)
        assert DATE not in schedules

    def test_additional_outage_creates_the_day(self) -> None:
        schedules: dict = {}  # type: ignore[type-arg]
        apply_modifications(schedules, {DATE: {1.1: ["MOD:additional:10:00-12:00"]}}, LOGGER)
        assert schedules[DATE] == {1.1: ["10:00-12:00"]}


class TestEarlyStartTooFar:
    def test_far_slot_is_not_stretched_only_warns(self, caplog: pytest.LogCaptureFixture) -> None:
        """'з 00:11 додатково ... черги 3.1' has no end: do not pull the 10:00 slot back."""
        slots = ["10:00-16:30", "20:00-24:00"]
        with caplog.at_level("WARNING"):
            result = modify_time_slots(slots, "early_start", "00:11", DATE, 3.1, LOGGER)
        assert result == slots
        assert "Ignoring early start" in caplog.text

    def test_real_announcements_still_move_the_slot(self) -> None:
        # 3.5 h and 45 min in the real channel history
        assert modify_time_slots(["22:00-23:59"], "early_start", "18:30", DATE, 3.2, LOGGER) == [
            "18:30-23:59"
        ]
        assert modify_time_slots(["08:00-10:00"], "early_start", "07:15", DATE, 2.1, LOGGER) == [
            "07:15-10:00"
        ]


class TestCancelWindow:
    def test_window_removes_exactly_that_part(self) -> None:
        slots = ["08:00-10:00", "12:00-16:00"]
        result = modify_time_slots(slots, "cancel", "12:00-14:00", DATE, 1.1, LOGGER)
        assert result == ["08:00-10:00", "14:00-16:00"]

    def test_window_hits_the_named_slot_not_the_current_one(self) -> None:
        """Posted at 09:00 about 18:00-20:00: the 08:00-10:00 outage stays."""
        slots = ["08:00-10:00", "18:00-20:00"]
        result = modify_time_slots(slots, "cancel", "18:00-20:00", DATE, 3.1, LOGGER)
        assert result == ["08:00-10:00"]

    def test_window_without_outage_warns(self, caplog: pytest.LogCaptureFixture) -> None:
        slots = ["08:00-10:00"]
        with caplog.at_level("WARNING"):
            result = modify_time_slots(slots, "cancel", "18:00-20:00", DATE, 3.1, LOGGER)
        assert result == slots
        assert "no outage in that window" in caplog.text


class TestRepeatedCancel:
    SLOTS = ("12:00-16:00", "20:00-24:00")

    def test_repeat_does_not_remove_the_next_outage(self) -> None:
        cancelled: list[str] = []
        first = modify_time_slots(
            list(self.SLOTS), "cancel", "12:10", DATE, 3.1, LOGGER, cancelled=cancelled
        )
        assert first == ["20:00-23:59"]
        again = modify_time_slots(first, "cancel", "12:40", DATE, 3.1, LOGGER, cancelled=cancelled)
        assert again == ["20:00-23:59"]

    def test_later_cancellation_of_another_slot_still_applies(self) -> None:
        cancelled: list[str] = []
        first = modify_time_slots(
            list(self.SLOTS), "cancel", "12:10", DATE, 3.1, LOGGER, cancelled=cancelled
        )
        second = modify_time_slots(first, "cancel", "20:30", DATE, 3.1, LOGGER, cancelled=cancelled)
        assert second == []

    def test_batch_api_tracks_repeats_per_queue(self) -> None:
        schedules = {DATE: {3.1: list(self.SLOTS)}}
        mods = {DATE: {3.1: ["MOD:cancel:12:10", "MOD:cancel:12:40"]}}
        apply_modifications(schedules, mods, LOGGER)
        assert schedules[DATE][3.1] == ["20:00-23:59"]


class TestProlongBeforeTheDay:
    def test_extends_latest_slot_before_new_end_not_the_midnight_one(self) -> None:
        slots = ["00:00-06:00", "10:00-16:30", "20:00-23:59"]
        result = modify_time_slots(slots, "prolong", f"19:00@{BEFORE_DAY}", DATE, 4.1, LOGGER)
        assert result == ["00:00-06:00", "10:00-19:00", "20:00-23:59"]
