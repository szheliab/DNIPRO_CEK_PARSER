"""Image generators: state colours, job planning, rendering."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from pathlib import Path

import pytest
from PIL import Image

from cek_parser import document
from cek_parser.constants import KYIV_TZ
from cek_parser.images import data as image_data
from cek_parser.images.config import AVAILABLE_COLOR, OUTAGE_COLOR, POSSIBLE_COLOR
from cek_parser.images.full import generate_full_images, plan_image_jobs, render_full_schedule
from cek_parser.images.group import list_groups, output_filename, render_group_schedule
from cek_parser.images.states import split_colors, state_description

from .helpers import LOGGER, kyiv_today

TODAY = kyiv_today()


def day_key(offset: int) -> str:
    """Kyiv midnight of the calendar day ``offset`` days from today.

    Built from the calendar date, not by adding 86 400 s: on a DST switch day that
    sum lands an hour off midnight (on the wrong day's key).
    """
    target = datetime.combine(TODAY.date() + timedelta(days=offset), time(0), tzinfo=KYIV_TZ)
    return str(int(target.timestamp()))


def make_document(days: int = 2) -> dict:  # type: ignore[type-arg]
    schedules = {
        (TODAY.replace(day=TODAY.day)).strftime("%d.%m.%Y"): {1.1: ["07:00-10:30"]},
    }
    doc = document.generate_json(schedules, {}, "dnipro", LOGGER)
    first = next(iter(doc["fact"]["data"].values()))
    for offset in range(1, days):
        doc["fact"]["data"][day_key(offset)] = {k: dict(v) for k, v in first.items()}
    return doc


class TestStates:
    @pytest.mark.parametrize(
        ("state", "previous", "following", "expected"),
        [
            ("yes", "yes", "yes", (AVAILABLE_COLOR, AVAILABLE_COLOR)),
            ("no", "yes", "yes", (OUTAGE_COLOR, OUTAGE_COLOR)),
            ("maybe", "yes", "yes", (POSSIBLE_COLOR, POSSIBLE_COLOR)),
            ("first", "yes", "yes", (OUTAGE_COLOR, AVAILABLE_COLOR)),
            ("first", "yes", "no", (OUTAGE_COLOR, OUTAGE_COLOR)),
            ("second", "yes", "yes", (AVAILABLE_COLOR, OUTAGE_COLOR)),
            ("second", "no", "yes", (OUTAGE_COLOR, OUTAGE_COLOR)),
            ("mfirst", "yes", "no", (POSSIBLE_COLOR, OUTAGE_COLOR)),
            ("msecond", "maybe", "yes", (POSSIBLE_COLOR, POSSIBLE_COLOR)),
            ("unknown", "yes", "yes", (AVAILABLE_COLOR, AVAILABLE_COLOR)),
        ],
    )
    def test_split_colors(
        self, state: str, previous: str, following: str, expected: tuple[tuple[int, ...], ...]
    ) -> None:
        assert split_colors(state, previous, following) == expected

    def test_description_prefers_preset(self) -> None:
        assert state_description("yes", {"time_type": {"yes": "Є світло"}}) == "Є світло"
        assert state_description("yes", {}) == "Світло є"
        assert state_description("???", {}) == "Невідомий стан"


class TestDataHelpers:
    def test_group_order_is_stable_within_main_number(self) -> None:
        keys = ["GPV2.1", "GPV1", "GPV1.2", "GPV1.1"]
        assert sorted(keys, key=image_data.group_sort_key) == ["GPV1", "GPV1.2", "GPV1.1", "GPV2.1"]

    def test_day_month_has_no_leading_zero(self) -> None:
        assert image_data.format_day_month(date(2026, 12, 3)) == "3 грудня"

    def test_published_text_fallbacks(self) -> None:
        assert image_data.published_text({"fact": {"update": "10.12.2026 13:16"}}) == (
            "10.12.2026 13:16"
        )
        assert image_data.published_text({"lastUpdated": "2026-12-10T11:16:01Z"}) == (
            "2026-12-10T11:16:01Z"
        )

    def test_find_latest_json(self, tmp_path: Path) -> None:
        with pytest.raises(FileNotFoundError):
            image_data.find_latest_json(tmp_path)
        (tmp_path / "a.json").write_text("{}")
        assert image_data.find_latest_json(tmp_path).name == "a.json"


class TestPlanImageJobs:
    today = TODAY.date()

    def test_today_and_tomorrow(self) -> None:
        jobs = plan_image_jobs({day_key(1): {}, day_key(0): {}}, self.today)
        assert [job.filename for job in jobs] == ["gpv-all-today.png", "gpv-all-tomorrow.png"]

    def test_single_old_date_becomes_today(self) -> None:
        jobs = plan_image_jobs({day_key(-5): {}}, self.today)
        assert [job.filename for job in jobs] == ["gpv-all-today.png"]

    def test_far_future_is_skipped(self) -> None:
        jobs = plan_image_jobs({day_key(0): {}, day_key(5): {}}, self.today)
        assert [job.filename for job in jobs] == ["gpv-all-today.png"]

    def test_falls_back_to_latest_date(self) -> None:
        jobs = plan_image_jobs({day_key(-3): {}, day_key(7): {}}, self.today)
        assert [job.day_key for job in jobs] == [day_key(7)]

    def test_empty_raises(self) -> None:
        with pytest.raises(ValueError, match=r"fact\.data"):
            plan_image_jobs({}, self.today)


class TestRendering:
    def test_full_image_size_follows_queue_count(self) -> None:
        doc = make_document()
        image = render_full_schedule(doc, day_key(0), "10.12.2026")
        assert image.size == (60 * 2 + 140 + 24 * 44, 60 * 2 + 34 + 90 + 12 * 36 + 60 + 40)

    def test_group_image_size_follows_day_count(self) -> None:
        image = render_group_schedule(make_document(2), "GPV1.1")
        assert image.size == (60 * 2 + 160 + 24 * 44, 60 * 2 + 34 + 70 + 2 * 36 + 80 + 85)

    def test_generate_full_images_writes_scaled_pngs(self, tmp_path: Path) -> None:
        paths = generate_full_images(make_document(2), tmp_path, TODAY.date())
        assert [p.name for p in paths] == ["gpv-all-today.png", "gpv-all-tomorrow.png"]
        with Image.open(paths[0]) as png:
            assert png.width % 3 == 0

    def test_generate_requires_fact_keys(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="fact"):
            generate_full_images({"fact": {}}, tmp_path, TODAY.date())

    def test_group_helpers(self) -> None:
        doc = make_document(2)
        assert list_groups(doc)[0] == "GPV1.1"
        assert output_filename("GPV1.2") == "gpv-1-2-emergency.png"
        assert output_filename("GPV1") == "gpv-1-emergency.png"

    def test_groups_are_collected_across_displayed_days(self) -> None:
        doc = {"fact": {"data": {"1": {"GPV1.1": {}}, "2": {"GPV1.1": {}, "GPV1": {}}}}}
        assert list_groups(doc) == ["GPV1.1", "GPV1"]
