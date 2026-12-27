"""Pure parsing helpers: dates, partial updates, telegram widgets, schedules."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from cek_parser.constants import KYIV_TZ
from cek_parser.parsing import dates, partial, telegram
from cek_parser.parsing.schedules import extract_all_schedules, extract_queue_numbers

from .helpers import LOGGER, hours_ago, kyiv_today, message_widget, page, ukrainian_date


class TestQueueNumbers:
    def test_only_decimal_queues(self) -> None:
        assert extract_queue_numbers("черги 1.1, 2.2 та 3 і 10.1") == [1.1, 2.2]


class TestExtractDate:
    def test_parses_day_and_month(self) -> None:
        today = kyiv_today()
        text = f"Графік на {ukrainian_date(today)}"
        assert dates.extract_date(text, today.year, LOGGER) == (
            f"{today.day:02d}.{today.month:02d}.{today.year}"
        )

    def test_unknown_month_is_ignored(self) -> None:
        assert dates.extract_date("на 5 абракадабра", 2026, LOGGER) is None

    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            ("5 січня", "05.01.2027"),  # January seen in December -> next year
            ("10 грудня", "10.12.2026"),
            ("1 листопада", "01.11.2027"),  # any month before the current one rolls over
        ],
    )
    def test_month_before_current_rolls_over_to_next_year(
        self, monkeypatch: pytest.MonkeyPatch, text: str, expected: str
    ) -> None:
        december = datetime(2026, 12, 10, 12, 0, tzinfo=KYIV_TZ)
        monkeypatch.setattr(dates, "kyiv_now", lambda: december)
        assert dates.extract_date(text, 2026, LOGGER) == expected

    def test_no_date(self) -> None:
        assert dates.extract_date("без дати", 2026, LOGGER) is None

    def test_number_before_the_date_is_skipped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        december = datetime(2026, 12, 10, 12, 0, tzinfo=KYIV_TZ)
        monkeypatch.setattr(dates, "kyiv_now", lambda: december)
        text = "Через 15 хвилин зміни в ГПВ 11 ГРУДНЯ"
        assert dates.extract_date(text, 2026, LOGGER) == "11.12.2026"

    @pytest.mark.parametrize("text", ["31 листопада", "30 лютого", "0 грудня", "45 грудня"])
    def test_impossible_date_is_ignored(self, monkeypatch: pytest.MonkeyPatch, text: str) -> None:
        december = datetime(2026, 12, 10, 12, 0, tzinfo=KYIV_TZ)
        monkeypatch.setattr(dates, "kyiv_now", lambda: december)
        assert dates.extract_date(f"ГПВ на {text}", 2026, LOGGER) is None

    def test_impossible_date_falls_through_to_a_real_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        december = datetime(2026, 12, 10, 12, 0, tzinfo=KYIV_TZ)
        monkeypatch.setattr(dates, "kyiv_now", lambda: december)
        text = "31 листопада (помилка), правильно: 11 грудня"
        assert dates.extract_date(text, 2026, LOGGER) == "11.12.2026"

    @pytest.mark.parametrize(
        ("text", "posted", "expected"),
        [
            # mistyped month: the day after the post, the post day, a later month
            ("27 ЛИСТОПАДА", (2026, 12, 26), "27.12.2026"),
            ("26 ЛИСТОПАДА", (2026, 12, 26), "26.12.2026"),
            ("27 ЛЮТОГО", (2026, 12, 26), "27.12.2026"),
            # ... naming a day that does not exist
            ("31 ЛИСТОПАДА", (2026, 12, 30), "31.12.2026"),
            # ... across the month and year boundary
            ("1 ГРУДНЯ", (2026, 12, 31), "01.01.2027"),
            # plausible dates stay, in the year near the post
            ("28 ГРУДНЯ", (2026, 12, 26), "28.12.2026"),
            ("3 січня", (2026, 12, 26), "03.01.2027"),
            ("31 грудня", (2027, 1, 1), "31.12.2026"),
            # a plausible date wins over correcting another one
            ("Замість 26 листопада: ГПВ 27 грудня", (2026, 12, 26), "27.12.2026"),
            # the day does not match the post: not guessed
            ("5 листопада", (2026, 12, 26), "05.11.2027"),
            ("без дати", (2026, 12, 26), None),
        ],
    )
    def test_date_is_resolved_near_the_post(
        self,
        monkeypatch: pytest.MonkeyPatch,
        text: str,
        posted: tuple[int, int, int],
        expected: str | None,
    ) -> None:
        posted_at = datetime(*posted, 23, 39, tzinfo=KYIV_TZ)
        monkeypatch.setattr(dates, "kyiv_now", lambda: posted_at)
        assert dates.extract_date(text, posted_at.year, LOGGER, posted_at) == expected

    def test_post_day_is_taken_in_kyiv_time(self) -> None:
        # 23:30 UTC on 26 December is already 27 December in Kyiv
        posted = datetime(2026, 12, 26, 23, 30, tzinfo=UTC)
        assert dates.extract_date("28 листопада", 2026, LOGGER, posted) == "28.12.2026"


class TestPartialUpdates:
    @pytest.mark.parametrize(
        "message",
        [
            "Зміни в ГПВ на 15 січня з 19:00 до 24:00",
            "Повідомляємо про зміни в графіку з 19:00",
        ],
    )
    def test_detected(self, message: str) -> None:
        assert partial.is_partial_schedule_update(message)

    def test_full_schedule_is_not_partial(self) -> None:
        assert not partial.is_partial_schedule_update("Графік на 15 січня\nЧерга 1.1\n00:00-02:00")

    def test_header_range_is_zero_padded(self) -> None:
        assert partial.extract_time_range_from_header("зміни з 9:00 до 24:00") == ("09:00", "24:00")

    def test_header_range_only_looks_at_first_200_characters(self) -> None:
        assert partial.extract_time_range_from_header("x" * 200 + " з 19:00 до 24:00") is None


class TestTelegramPage:
    def test_reads_text_and_kyiv_timestamp(self) -> None:
        posted = hours_ago(1)
        content = page(message_widget("Черга 1.1\n00:00-02:00", posted))
        ((text, timestamp),) = telegram.iter_messages(content, LOGGER)
        assert text == "Черга 1.1\n00:00-02:00"
        assert timestamp is not None
        assert timestamp.utcoffset() == posted.utcoffset()
        assert abs((timestamp - posted).total_seconds()) < 1

    def test_message_without_text_is_skipped(self) -> None:
        content = b'<div class="tgme_widget_message"><img src="x"/></div>'
        assert telegram.iter_messages(content, LOGGER) == []

    def test_missing_timestamp_is_none(self) -> None:
        content = (
            b'<div class="tgme_widget_message">'
            b'<div class="tgme_widget_message_text">hello</div></div>'
        )
        assert telegram.iter_messages(content, LOGGER) == [("hello", None)]


class TestExtractAllSchedules:
    def test_cherga_block_format(self) -> None:
        message = "🔹 Черга 1.1\n10:00-12:00\n14:00-20:00\n🔹 Черга 1.2\n00:00-02:00"
        assert extract_all_schedules(message) == {
            1.1: ["10:00-12:00", "14:00-20:00"],
            1.2: ["00:00-02:00"],
        }

    def test_midnight_end_becomes_24(self) -> None:
        assert extract_all_schedules("🔹 Черга 1.1\n20:00-00:00") == {1.1: ["20:00-24:00"]}

    def test_pin_format_deduplicates(self) -> None:
        message = "📌 1.1 з 15:00 по 22:00 і ще раз з 15:00 по 22:00"
        assert extract_all_schedules(message) == {1.1: ["15:00-22:00"]}

    def test_no_schedule(self) -> None:
        assert extract_all_schedules("просто текст") == {}


class TestProlongQueueLists:
    @pytest.mark.parametrize(
        ("text", "queues"),
        [
            ("до 13:00 подовжено відключення черги 1.1", [1.1]),
            ("до 13:00 подовжено відключення черг 1.1 та 1.2", [1.1, 1.2]),
            ("до 13:00 подовжено відключення підчерг 1.1, 1.2 і 2.1", [1.1, 1.2, 2.1]),
        ],
    )
    def test_prolong_captures_all_queues(self, text: str, queues: list[float]) -> None:
        from cek_parser.parsing.modifications import extract_modifications

        mods = extract_modifications(text, LOGGER)
        assert [(q, t) for q, mod_type, t in mods if mod_type == "prolong"] == [
            (queue, "13:00") for queue in queues
        ]


class TestCancelQueueLists:
    @pytest.mark.parametrize(
        ("text", "queues"),
        [
            ("скасовано відключення черги 3.1", [3.1]),
            ("скасовано відключення черг 1.1 та 1.2", [1.1, 1.2]),
            ("скасовано відключення черг 1.1, 1.2 і 2.1", [1.1, 1.2, 2.1]),
        ],
    )
    def test_cancel_captures_all_queues(self, text: str, queues: list[float]) -> None:
        from cek_parser.parsing.modifications import extract_modifications

        mods = extract_modifications(text, LOGGER)
        found = [queue for queue, mod_type, _ in mods if mod_type == "cancel"]
        assert found == queues
