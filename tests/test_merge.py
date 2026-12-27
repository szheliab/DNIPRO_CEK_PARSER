"""Choosing a day's schedule: base message plus partial updates."""

from __future__ import annotations

from cek_parser.merge import Operation, _trim_slots, select_day_schedule
from cek_parser.modifications_apply import apply_modification

from .helpers import LOGGER

DATE = "10.12.2026"
QUEUES = [float(f"{n}.{m}") for n in range(1, 7) for m in (1, 2)]


def full(timestamp: float, slot: str = "08:00-12:00") -> dict:  # type: ignore[type-arg]
    return {
        "timestamp": timestamp,
        "schedules": {queue: [slot] for queue in QUEUES},
        "is_partial": False,
        "time_range": None,
    }


def update(timestamp: float, queue: float, slots: list[str], time_range) -> dict:  # type: ignore[no-untyped-def, type-arg]
    return {
        "timestamp": timestamp,
        "schedules": {queue: slots},
        "is_partial": True,
        "time_range": time_range,
    }


class TestTrimSlots:
    def test_slot_outside_range_is_kept(self) -> None:
        assert _trim_slots(["01:00-02:00"], DATE, ("10:00", "12:00"), 1.1, LOGGER) == [
            "01:00-02:00"
        ]

    def test_slot_inside_range_is_removed(self) -> None:
        assert _trim_slots(["10:30-11:30"], DATE, ("10:00", "12:00"), 1.1, LOGGER) == []

    def test_slot_is_cut_at_the_start_of_the_range(self) -> None:
        assert _trim_slots(["08:00-11:00"], DATE, ("10:00", "12:00"), 1.1, LOGGER) == [
            "08:00-10:00"
        ]

    def test_slot_is_cut_at_the_end_of_the_range(self) -> None:
        assert _trim_slots(["11:00-14:00"], DATE, ("10:00", "12:00"), 1.1, LOGGER) == [
            "12:00-14:00"
        ]

    def test_range_inside_slot_splits_it(self) -> None:
        assert _trim_slots(["08:00-14:00"], DATE, ("10:00", "12:00"), 1.1, LOGGER) == [
            "08:00-10:00",
            "12:00-14:00",
        ]

    def test_range_up_to_midnight_keeps_24_00_marker(self) -> None:
        assert _trim_slots(["08:00-24:00"], DATE, ("10:00", "24:00"), 1.1, LOGGER) == [
            "08:00-10:00"
        ]

    def test_modification_markers_survive(self) -> None:
        assert _trim_slots(["MOD:cancel:00:00"], DATE, ("10:00", "12:00"), 1.1, LOGGER) == [
            "MOD:cancel:00:00"
        ]


class TestSelectDaySchedule:
    def test_base_with_partial_update(self) -> None:
        messages = [
            update(200, 1.1, ["10:00-11:00"], ("09:00", "13:00")),
            full(100),
        ]
        selection = select_day_schedule(DATE, messages, LOGGER)
        assert selection is not None
        chosen, description = selection
        assert chosen["timestamp"] == 100
        assert chosen["schedules"][1.1] == ["08:00-09:00", "10:00-11:00"]
        assert chosen["schedules"][1.2] == ["08:00-12:00"]
        assert "1 partial" in description

    def test_partial_update_older_than_base_is_ignored(self) -> None:
        messages = [update(50, 1.1, ["10:00-11:00"], ("09:00", "13:00")), full(100)]
        chosen, _ = select_day_schedule(DATE, messages, LOGGER)  # type: ignore[misc]
        assert chosen["schedules"][1.1] == ["08:00-12:00"]

    def test_partial_update_without_range_replaces_whole_queue(self) -> None:
        messages = [full(100), update(200, 1.1, ["20:00-22:00"], None)]
        chosen, _ = select_day_schedule(DATE, messages, LOGGER)  # type: ignore[misc]
        assert chosen["schedules"][1.1] == ["20:00-22:00"]

    def test_latest_full_message_is_the_base(self) -> None:
        chosen, _ = select_day_schedule(
            DATE, [full(100, "01:00-02:00"), full(300, "03:00-04:00")], LOGGER
        )  # type: ignore[misc]
        assert chosen["schedules"][1.1] == ["03:00-04:00"]

    def test_without_full_message_latest_message_is_used(self) -> None:
        only = {"timestamp": 5, "schedules": {1.1: ["01:00-02:00"]}, "is_partial": False}
        chosen, description = select_day_schedule(DATE, [only], LOGGER)  # type: ignore[misc]
        assert chosen is only
        assert description == "fallback message"

    def test_no_messages(self) -> None:
        assert select_day_schedule(DATE, [], LOGGER) is None


def mod(timestamp: float, queue: float, entry: str) -> Operation:
    """An operation that applies ``entry`` the way the scraper does."""
    return Operation(
        timestamp,
        queue,
        entry,
        lambda day: apply_modification(day, DATE, queue, entry, LOGGER),
    )


class TestReplayOrder:
    def test_later_partial_update_survives_an_older_cancellation(self) -> None:
        """Cancel (t=150) of the 18:00 outage, then a partial update (t=200) replaces it."""
        base = full(100, "18:00-20:00")
        partial = update(200, 1.1, ["19:00-21:00"], ("17:00", "22:00"))
        chosen, _ = select_day_schedule(  # type: ignore[misc]
            DATE, [base, partial], LOGGER, [mod(150, 1.1, "MOD:cancel:18:30")]
        )
        assert chosen["schedules"][1.1] == ["19:00-21:00"]

    def test_cancellation_after_a_partial_update_removes_the_new_slot(self) -> None:
        base = full(100, "18:00-20:00")
        partial = update(200, 1.1, ["19:00-21:00"], ("17:00", "22:00"))
        chosen, _ = select_day_schedule(  # type: ignore[misc]
            DATE, [base, partial], LOGGER, [mod(250, 1.1, "MOD:cancel:19:30")]
        )
        assert chosen["schedules"][1.1] == []

    def test_operations_older_than_the_base_are_ignored(self) -> None:
        chosen, _ = select_day_schedule(  # type: ignore[misc]
            DATE, [full(100, "18:00-20:00")], LOGGER, [mod(50, 1.1, "MOD:cancel:18:30")]
        )
        assert chosen["schedules"][1.1] == ["18:00-20:00"]


class TestRepeatedAnnouncements:
    SLOT = "MOD:additional:13:00-15:00"

    def test_identical_neighbours_are_applied_once(self) -> None:
        operations = [mod(150, 1.1, self.SLOT), mod(160, 1.1, self.SLOT)]
        chosen, _ = select_day_schedule(DATE, [full(100, "08:00-09:00")], LOGGER, operations)  # type: ignore[misc]
        assert chosen["schedules"][1.1] == ["08:00-09:00", "13:00-15:00"]

    def test_repeat_after_a_cancellation_is_not_dropped(self) -> None:
        """Add 13:00-15:00, cancel it at 13:30, announce it again at 14:00."""
        operations = [
            mod(150, 1.1, self.SLOT),
            mod(160, 1.1, "MOD:cancel:13:30"),
            mod(170, 1.1, self.SLOT),
        ]
        chosen, _ = select_day_schedule(DATE, [full(100, "08:00-09:00")], LOGGER, operations)  # type: ignore[misc]
        assert chosen["schedules"][1.1] == ["08:00-09:00", "13:00-15:00"]

    def test_outdated_copy_does_not_hide_a_valid_repeat(self) -> None:
        operations = [mod(50, 1.1, self.SLOT), mod(150, 1.1, self.SLOT)]
        chosen, _ = select_day_schedule(DATE, [full(100, "08:00-09:00")], LOGGER, operations)  # type: ignore[misc]
        assert chosen["schedules"][1.1] == ["08:00-09:00", "13:00-15:00"]
