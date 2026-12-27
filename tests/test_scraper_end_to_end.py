"""PowercutScraper on fake Telegram pages (no network)."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from cek_parser import scraper as scraper_module
from cek_parser.constants import KYIV_TZ
from cek_parser.scraper import PowercutScraper

from .helpers import (
    LOGGER,
    FakeSession,
    full_schedule_text,
    hours_ago,
    kyiv_today,
    message_widget,
    page,
    ukrainian_date,
)


def scrape(*widgets: str, **kwargs: object) -> tuple[PowercutScraper, dict]:  # type: ignore[type-arg]
    scraper = PowercutScraper(
        "https://t.me/s/test",
        logger=LOGGER,
        session=FakeSession(page(*widgets)),  # type: ignore[arg-type]
        **kwargs,  # type: ignore[arg-type]
    )
    return scraper, scraper.scrape_messages()


def today_key() -> str:
    return kyiv_today().strftime("%d.%m.%Y")


class TestScrapeMessages:
    def test_full_schedule_for_today(self) -> None:
        label = ukrainian_date(kyiv_today())
        _, schedules = scrape(message_widget(full_schedule_text(label), hours_ago(3)))
        assert set(schedules) == {today_key()}
        assert len(schedules[today_key()]) == 12
        assert schedules[today_key()][1.1] == ["07:00-10:00"]

    def test_latest_full_schedule_wins(self) -> None:
        label = ukrainian_date(kyiv_today())
        _, schedules = scrape(
            message_widget(full_schedule_text(label, "07:00-10:00"), hours_ago(5)),
            message_widget(full_schedule_text(label, "08:00-11:00"), hours_ago(2)),
        )
        assert schedules[today_key()][3.2] == ["08:00-11:00"]

    def test_past_dates_are_ignored(self) -> None:
        yesterday = ukrainian_date(kyiv_today() - timedelta(days=1))
        _, schedules = scrape(message_widget(full_schedule_text(yesterday), hours_ago(30)))
        assert schedules == {}

    def test_other_city_is_ignored(self) -> None:
        label = ukrainian_date(kyiv_today())
        text = "м. Павлоград\n" + full_schedule_text(label)
        _, schedules = scrape(message_widget(text, hours_ago(1)))
        assert schedules == {}

    def test_date_defaults_to_post_date(self) -> None:
        text = full_schedule_text("сьогодні")
        _, schedules = scrape(message_widget(text, hours_ago(0)))
        assert today_key() in schedules

    @pytest.mark.parametrize("day", [27, 31])  # 31 November does not exist
    def test_mistyped_month_belongs_to_the_day_after_the_post(
        self, monkeypatch: pytest.MonkeyPatch, day: int
    ) -> None:
        posted = datetime(2026, 12, day - 1, 23, 39, tzinfo=KYIV_TZ)
        midnight = posted.replace(hour=0, minute=0)
        monkeypatch.setattr(scraper_module, "kyiv_now", lambda: posted)
        monkeypatch.setattr(scraper_module, "kyiv_midnight", lambda: midnight)
        _, schedules = scrape(
            message_widget(full_schedule_text(f"{day - 1} ГРУДНЯ", "08:00-11:00"), midnight),
            message_widget(full_schedule_text(f"{day} ЛИСТОПАДА"), posted),
        )
        assert set(schedules) == {f"{day - 1}.12.2026", f"{day}.12.2026"}
        assert schedules[f"{day - 1}.12.2026"][1.1] == ["08:00-11:00"]
        assert schedules[f"{day}.12.2026"][1.1] == ["07:00-10:00"]

    def test_partial_update_replaces_its_time_range(self) -> None:
        label = ukrainian_date(kyiv_today())
        update = f"Зміни на {label} з 12:00 до 24:00\n🔹 Черга 1.1\n13:00-15:00"
        _, schedules = scrape(
            message_widget(full_schedule_text(label, "07:00-10:00"), hours_ago(6)),
            message_widget(update, hours_ago(1)),
        )
        assert schedules[today_key()][1.1] == ["07:00-10:00", "13:00-15:00"]
        assert schedules[today_key()][1.2] == ["07:00-10:00"]

    def test_modification_after_base_schedule_is_applied(self) -> None:
        label = ukrainian_date(kyiv_today())
        extra = f"На {label} з 01:00 до 03:00 додатково застосовується відключення черги 2.1"
        _, schedules = scrape(
            message_widget(full_schedule_text(label), hours_ago(6)),
            message_widget(extra, hours_ago(1)),
        )
        assert schedules[today_key()][2.1] == ["01:00-03:00", "07:00-10:00"]

    def test_modification_before_base_schedule_is_ignored(self) -> None:
        label = ukrainian_date(kyiv_today())
        extra = f"На {label} з 01:00 до 03:00 додатково застосовується відключення черги 2.1"
        _, schedules = scrape(
            message_widget(extra, hours_ago(6)),
            message_widget(full_schedule_text(label), hours_ago(1)),
        )
        assert schedules[today_key()][2.1] == ["07:00-10:00"]

    def test_custom_schedule_is_collected(self) -> None:
        label = ukrainian_date(kyiv_today())
        text = (
            f"📢 Шановні мешканці м. Дніпро! На {label} діє окремий графік.\n"
            "📌 1 черга:\n✔️ 00:00 - 02:00;\n📌 2 черга:\n✔️ 02:00 - 06:00;"
        )
        scraper, _ = scrape(message_widget(text, hours_ago(1)))
        ((_, queues),) = scraper.custom_schedules.values()
        assert queues == {1: ["00:00-02:00"], 2: ["02:00-06:00"]}


class TestGenerateJson:
    def test_json_matches_schedule(self) -> None:
        label = ukrainian_date(kyiv_today())
        scraper, schedules = scrape(message_widget(full_schedule_text(label), hours_ago(2)))
        doc = scraper.generate_json(schedules)
        ((_, day),) = doc["fact"]["data"].items()
        assert day["GPV4.2"]["8"] == "no"
        assert day["GPV4.2"]["12"] == "yes"


class TestCancellation:
    def test_cancel_removes_the_slot_in_progress_when_posted(self) -> None:
        today = kyiv_today()
        label = ukrainian_date(today)
        base = full_schedule_text(label, "00:00-01:00").replace(
            "🔹 Черга 3.1\n00:00-01:00", "🔹 Черга 3.1\n00:00-01:00\n22:00-23:00"
        )
        cancel = f"На {label} скасовано відключення черги 3.1"
        posted = today.replace(hour=0, minute=30)
        _, schedules = scrape(
            message_widget(base, today - timedelta(hours=2)),
            message_widget(cancel, posted),
        )
        assert schedules[today_key()][3.1] == ["22:00-23:00"]
        assert schedules[today_key()][3.2] == ["00:00-01:00"]


class TestProlongation:
    def test_prolong_extends_the_slot_in_progress_when_posted(self) -> None:
        today = kyiv_today()
        label = ukrainian_date(today)
        base = full_schedule_text(label, "00:00-01:00").replace(
            "🔹 Черга 2.1\n00:00-01:00", "🔹 Черга 2.1\n00:00-01:00\n22:00-23:00"
        )
        prolong = f"На {label} до 02:00 подовжено відключення черги 2.1"
        _, schedules = scrape(
            message_widget(base, today - timedelta(hours=2)),
            message_widget(prolong, today.replace(hour=0, minute=40)),
        )
        assert schedules[today_key()][2.1] == ["00:00-02:00", "22:00-23:00"]


class TestDateKeys:
    def test_text_date_and_post_date_name_the_same_day(self) -> None:
        """A dateless modification joins the base schedule whose date came from its text."""
        today = kyiv_today()
        label = ukrainian_date(today)
        extra = "з 03:00 до 04:00 додатково застосовується відключення черги 2.1"
        _, schedules = scrape(
            message_widget(full_schedule_text(label), today.replace(hour=0, minute=5)),
            message_widget(extra, today.replace(hour=0, minute=10)),
        )
        assert list(schedules) == [today_key()]
        assert schedules[today_key()][2.1] == ["03:00-04:00", "07:00-10:00"]


class TestModificationOrder:
    def test_modifications_are_replayed_in_posting_order(self) -> None:
        """Prolong (09:50) then cancel (10:30): the cancel hits the prolonged morning slot.

        Replaying cancellations before prolongations (alphabetical order) would remove the
        evening slot instead.
        """
        today = kyiv_today()
        label = ukrainian_date(today)
        base = full_schedule_text(label, "00:00-01:00").replace(
            "🔹 Черга 2.1\n00:00-01:00", "🔹 Черга 2.1\n08:00-10:00\n18:00-20:00"
        )
        prolong = f"На {label} до 11:00 подовжено відключення черги 2.1"
        cancel = f"На {label} скасовано відключення черги 2.1"
        _, schedules = scrape(
            message_widget(base, today - timedelta(hours=2)),
            message_widget(prolong, today.replace(hour=9, minute=50)),
            message_widget(cancel, today.replace(hour=10, minute=30)),
        )
        assert schedules[today_key()][2.1] == ["18:00-20:00"]


class TestNewYearNight:
    def test_year_comes_from_kyiv_time(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # 23:00 UTC on 31.12 is already 01:00 on 1 January in Kyiv
        new_year = datetime(2027, 1, 1, 1, 0, tzinfo=KYIV_TZ)
        monkeypatch.setattr(scraper_module, "kyiv_now", lambda: new_year)
        scraper = PowercutScraper(
            "https://t.me/s/test",
            logger=LOGGER,
            session=FakeSession(page()),  # type: ignore[arg-type]
        )
        assert scraper.current_year == 2027


class TestPhantomDays:
    def test_cancellation_posted_today_for_tomorrow_creates_no_day(self) -> None:
        today = kyiv_today()
        label = ukrainian_date(today)
        tomorrow_label = ukrainian_date(today + timedelta(days=1))
        base = full_schedule_text(label, "00:00-01:00")
        cancel = f"На {tomorrow_label} скасовано відключення черги 3.1"
        _, schedules = scrape(
            message_widget(base, today - timedelta(hours=2)),
            message_widget(cancel, today.replace(hour=10)),
        )
        assert set(schedules) == {today_key()}


class TestCancellationRules:
    def _base(self, label: str, slots: str) -> str:
        return full_schedule_text(label, "00:00-01:00").replace(
            "🔹 Черга 3.1\n00:00-01:00", f"🔹 Черга 3.1\n{slots}"
        )

    def test_window_cancels_the_named_outage(self) -> None:
        today = kyiv_today()
        label = ukrainian_date(today)
        cancel = f"На {label} скасовано відключення черги 3.1 - з 18:00 до 20:00"
        _, schedules = scrape(
            message_widget(
                self._base(label, "08:00-10:00\n18:00-20:00"), today - timedelta(hours=2)
            ),
            message_widget(cancel, today.replace(hour=9)),
        )
        assert schedules[today_key()][3.1] == ["08:00-10:00"]

    def test_window_cancellation_posted_the_day_before_applies(self) -> None:
        today = kyiv_today()
        tomorrow = today + timedelta(days=1)
        label = ukrainian_date(tomorrow)
        cancel = f"На {label} скасовано відключення черги 3.1 з 18:00 до 20:00"
        _, schedules = scrape(
            message_widget(self._base(label, "08:00-10:00\n18:00-20:00"), today.replace(hour=1)),
            message_widget(cancel, today.replace(hour=2)),
        )
        assert schedules[tomorrow.strftime("%d.%m.%Y")][3.1] == ["08:00-10:00"]

    def test_repeated_cancellation_removes_one_outage(self) -> None:
        today = kyiv_today()
        label = ukrainian_date(today)
        cancel = f"На {label} скасовано відключення черги 3.1"
        _, schedules = scrape(
            message_widget(
                self._base(label, "12:00-16:00\n20:00-23:00"), today - timedelta(hours=2)
            ),
            message_widget(cancel, today.replace(hour=12, minute=10)),
            message_widget(cancel, today.replace(hour=12, minute=40)),
        )
        assert schedules[today_key()][3.1] == ["20:00-23:00"]

    def test_prolongation_posted_the_day_before_skips_the_midnight_slot(self) -> None:
        today = kyiv_today()
        tomorrow = today + timedelta(days=1)
        label = ukrainian_date(tomorrow)
        prolong = f"Повідомляємо про зміни в ГПВ {label}, черга 3.1 подовжена до 19:00"
        _, schedules = scrape(
            message_widget(
                self._base(label, "00:00-06:00\n10:00-16:30\n20:00-23:00"), today.replace(hour=1)
            ),
            message_widget(prolong, today.replace(hour=2)),
        )
        assert schedules[tomorrow.strftime("%d.%m.%Y")][3.1] == [
            "00:00-06:00",
            "10:00-19:00",
            "20:00-23:00",
        ]


class TestOrphanAdditional:
    def test_additional_without_schedule_message_keeps_saved_outages(self) -> None:
        today = kyiv_today()
        label = ukrainian_date(today)
        key = str(int(today.timestamp()))
        # The day's schedule message has scrolled off the page; the saved JSON has it
        saved = {
            "regionId": "dnipro",
            "fact": {"data": {key: {"GPV2.1": {str(h): "yes" for h in range(1, 25)}}}},
            "lastUpdateStatus": {},
        }
        for hour in (9, 10, 11, 12, 19, 20, 21, 22):  # 08:00-12:00 and 18:00-22:00
            saved["fact"]["data"][key]["GPV2.1"][str(hour)] = "no"
        saved["fact"]["data"][key]["GPV2.1"]["17"] = "second"  # 16:30-17:00

        additional = f"{label}: з 14:00 до 16:00 додатково застосовується відключення черги 2.1"
        scraper, schedules = scrape(message_widget(additional, today.replace(hour=13)))
        assert schedules[today_key()][2.1] == ["14:00-16:00"]

        hours = scraper.generate_json(schedules, saved)["fact"]["data"][key]["GPV2.1"]
        outage = {hour: state for hour, state in hours.items() if state != "yes"}
        assert outage == {
            **{str(h): "no" for h in (9, 10, 11, 12, 15, 16, 19, 20, 21, 22)},
            "17": "second",
        }

    def test_schedule_message_on_the_page_still_replaces_saved_hours(self) -> None:
        today = kyiv_today()
        label = ukrainian_date(today)
        key = str(int(today.timestamp()))
        saved = {
            "regionId": "dnipro",
            "fact": {"data": {key: {"GPV1.1": {str(h): "no" for h in range(1, 25)}}}},
            "lastUpdateStatus": {},
        }
        scraper, schedules = scrape(
            message_widget(full_schedule_text(label, "07:00-10:00"), today.replace(hour=1))
        )
        hours = scraper.generate_json(schedules, saved)["fact"]["data"][key]["GPV1.1"]
        assert [hour for hour, state in hours.items() if state != "yes"] == ["8", "9", "10"]
