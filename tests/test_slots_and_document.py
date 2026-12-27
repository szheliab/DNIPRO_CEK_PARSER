"""Slot arithmetic, hour states and the JSON document builder."""

from __future__ import annotations

import re

import pytest

from cek_parser import document
from cek_parser.constants import ALL_KNOWN_QUEUES, HOUR_STATES
from cek_parser.slots import (
    combine_time_slots,
    create_default_hours,
    create_hours_from_schedules,
    get_queue_key,
    merge_hours,
)
from cek_parser.validation import validate_json_structure

from .helpers import LOGGER, kyiv_today

DATE = "10.12.2026"


class TestCombineTimeSlots:
    def test_merges_overlapping_and_contiguous(self) -> None:
        slots = ["10:00-12:00", "08:00-10:00", "11:00-13:00", "15:00-16:00"]
        assert combine_time_slots(DATE, slots) == ["08:00-13:00", "15:00-16:00"]

    def test_drops_modification_markers(self) -> None:
        assert combine_time_slots(DATE, ["MOD:cancel:00:00", "01:00-02:00"]) == ["01:00-02:00"]

    def test_empty(self) -> None:
        assert combine_time_slots(DATE, []) == []
        assert combine_time_slots(DATE, ["MOD:cancel:00:00"]) == []


class TestQueueKey:
    @pytest.mark.parametrize(
        ("queue", "key"), [(3.1, "GPV3.1"), (6.2, "GPV6.2"), (1.0, "GPV1.1"), (2.0, "GPV2.1")]
    )
    def test_key(self, queue: float, key: str) -> None:
        assert get_queue_key(queue) == key


class TestHours:
    def test_default_hours(self) -> None:
        hours = create_default_hours()
        assert list(hours) == [str(i) for i in range(1, 25)]
        assert set(hours.values()) == {"yes"}

    def test_full_hours_are_no(self) -> None:
        hours = create_hours_from_schedules(["07:00-10:00"])
        # key N covers the hour (N-1):00-N:00
        assert [hours[str(h)] for h in range(7, 12)] == ["yes", "no", "no", "no", "yes"]

    def test_half_hours(self) -> None:
        hours = create_hours_from_schedules(["07:30-09:00", "10:00-10:30"])
        assert hours["8"] == "second"
        assert hours["9"] == "no"
        assert hours["11"] == "first"

    def test_both_halves_make_full_outage(self) -> None:
        assert create_hours_from_schedules(["07:00-07:30", "07:30-08:00"])["8"] == "no"

    def test_to_midnight(self) -> None:
        hours = create_hours_from_schedules(["22:00-24:00"])
        assert hours["23"] == hours["24"] == "no"


class TestMergeHours:
    @pytest.mark.parametrize(
        ("old", "new", "expected"),
        [
            ("yes", "no", "no"),
            ("no", "yes", "no"),
            ("first", "second", "no"),
            ("first", "first", "first"),
            ("yes", "second", "second"),
            ("maybe", "first", "first"),
            ("maybe", "yes", "maybe"),
        ],
    )
    def test_union_per_hour(self, old: str, new: str, expected: str) -> None:
        existing = create_default_hours() | {"5": old}
        added = create_default_hours() | {"5": new}
        assert merge_hours(existing, added) == create_default_hours() | {"5": expected}


class TestDocument:
    def test_structure_keeps_published_key_order(self) -> None:
        doc = document.create_json_structure("dnipro")
        assert list(doc) == [
            "regionId",
            "lastUpdated",
            "fact",
            "preset",
            "lastUpdateStatus",
            "meta",
            "regionAffiliation",
        ]
        assert list(doc["fact"]) == ["data", "update", "today"]
        assert doc["regionId"] == "dnipro"

    def test_generate_fills_all_known_queues(self) -> None:
        today = kyiv_today().strftime("%d.%m.%Y")
        doc = document.generate_json({today: {1.1: ["07:00-10:00"]}}, {}, "dnipro", LOGGER)
        ((_, day),) = doc["fact"]["data"].items()
        assert next(iter(day)) == "GPV1.1"
        assert set(day) == set(ALL_KNOWN_QUEUES)
        assert day["GPV1.1"]["8"] == "no"
        assert set(day["GPV2.1"].values()) == {"yes"}
        assert validate_json_structure(doc, LOGGER)

    def test_update_fields_use_kyiv_time(self) -> None:
        doc = document.generate_json({}, {}, "dnipro", LOGGER)
        assert re.fullmatch(r"\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}", doc["fact"]["update"])
        assert doc["lastUpdated"].endswith("Z")
        assert doc["lastUpdateStatus"]["at"] == doc["lastUpdated"]

    def test_old_days_are_removed(self) -> None:
        today = kyiv_today()
        old = str(int(today.timestamp()) - 86400)
        existing = document.create_json_structure("dnipro")
        existing["fact"]["data"][old] = {"GPV1.1": create_default_hours()}
        doc = document.generate_json({}, {}, "dnipro", LOGGER, existing)
        assert old not in doc["fact"]["data"]


class TestValidation:
    def _valid(self) -> dict:  # type: ignore[type-arg]
        return document.generate_json(
            {kyiv_today().strftime("%d.%m.%Y"): {1.1: ["01:00-02:00"]}}, {}, "dnipro", LOGGER
        )

    def test_valid(self) -> None:
        assert validate_json_structure(self._valid(), LOGGER)

    def test_missing_field(self) -> None:
        doc = self._valid()
        del doc["meta"]
        assert not validate_json_structure(doc, LOGGER)

    def test_unknown_state(self) -> None:
        doc = self._valid()
        day = next(iter(doc["fact"]["data"].values()))
        day["GPV1.1"]["1"] = "bogus"
        assert "bogus" not in HOUR_STATES
        assert not validate_json_structure(doc, LOGGER)

    def test_missing_hour(self) -> None:
        doc = self._valid()
        day = next(iter(doc["fact"]["data"].values()))
        del day["GPV1.1"]["24"]
        assert not validate_json_structure(doc, LOGGER)
