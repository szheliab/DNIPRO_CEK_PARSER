import logging
import unittest

from src.cek_scraper import PowercutScraper


class ExtractModificationsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.scraper = PowercutScraper.__new__(PowercutScraper)
        self.scraper.logger = logging.getLogger(__name__)

    def test_extracts_additional_ranges_from_multiple_queue_groups(self) -> None:
        message = (
            '📢 Шановні споживачі! Повідомляємо про зміни в ГПВ 11 ЛИСТОПАДА, '
            'за розпорядженням диспетчерського центру НЕК "Укренерго" '
            "з 00:00 до 5:00 додатково застосовуються відлючення черги "
            "5.1, 5.2 ,6.1,6.2  та черги 1.1, 1.2 ,2.1,2.2- "
            "з 01:30 до 05:00 ‼️"
        )

        modifications = self.scraper.extract_modifications(message)

        self.assertTrue(self.scraper.is_partial_schedule_update(message))
        self.assertEqual(
            self.scraper.extract_time_range_from_header(message),
            ("00:00", "05:00"),
        )
        self.assertEqual(
            set(modifications),
            {
                (5.1, "additional", "00:00-05:00"),
                (5.2, "additional", "00:00-05:00"),
                (6.1, "additional", "00:00-05:00"),
                (6.2, "additional", "00:00-05:00"),
                (1.1, "additional", "01:30-05:00"),
                (1.2, "additional", "01:30-05:00"),
                (2.1, "additional", "01:30-05:00"),
                (2.2, "additional", "01:30-05:00"),
            },
        )

    def test_applies_early_start_to_nearest_upcoming_slot(self) -> None:
        message = (
            'Шановні споживачі! Повідомляємо про зміни в ГПВ 12 ЛИСТОПАДА, '
            'за розпорядженням диспетчерського центру НЕК "Укренерго" '
            "з 10:40 додатково застосовуються черги 2.1 та 2.2 ‼️"
        )
        modifications = self.scraper.extract_modifications(message)
        self.assertEqual(
            modifications,
            [(2.1, "early_start", "10:40"), (2.2, "early_start", "10:40")],
        )
        schedules = {
            "12.11.2026": {
                2.1: ["18:00-20:00", "12:00-15:00", "07:00-09:00"],
                2.2: ["11:30-13:00"],
                3.1: ["12:00-15:00"],
            }
        }
        self.scraper.apply_modifications(
            schedules,
            {"12.11.2026": {
                queue: [f"MOD:{kind}:{time}"]
                for queue, kind, time in modifications
            }},
        )
        self.assertEqual(schedules["12.11.2026"], {
            2.1: ["07:00-09:00", "10:40-15:00", "18:00-20:00"],
            2.2: ["10:40-13:00"],
            3.1: ["12:00-15:00"],
        })

    def test_singular_early_start_with_misspelled_outage(self) -> None:
        message = (
            '📢 Повідомляємо про зміни в ГПВ 08 ГРУДНЯ, за розпорядженням '
            'диспетчерського центру НЕК "Укренерго" з 18:30  додатково '
            "застосовується відлючення черги 3.2 ‼️"
        )
        modifications = self.scraper.extract_modifications(message)
        self.assertEqual(modifications, [(3.2, "early_start", "18:30")])
        schedules = {"08.12.2026": {3.2: ["08:00-15:00", "22:00-24:00"]}}
        self.scraper.apply_modifications(
            schedules,
            {"08.12.2026": {
                queue: [f"MOD:{kind}:{time}"]
                for queue, kind, time in modifications
            }},
        )
        self.assertEqual(
            schedules["08.12.2026"][3.2], ["08:00-15:00", "18:30-23:59"]
        )
        hours = self.scraper.create_hours_from_schedules(schedules["08.12.2026"][3.2])
        self.assertEqual(hours["19"], "second")
        self.assertEqual(hours["24"], "no")

    def test_prolongation_with_participle_after_queue(self) -> None:
        message = (
            '📢 Повідомляємо про зміни в ГПВ 08 ГРУДНЯ, за розпорядженням '
            'диспетчерського центру НЕК "Укренерго" '
            "черга 2.2 подовжена до 22:00  ‼️"
        )
        self.assertEqual(
            self.scraper.extract_modifications(message),
            [(2.2, "prolong", "22:00")],
        )

    def test_singular_correctly_spelled_early_start_is_not_duplicated(self) -> None:
        message = "з 18:30 додатково застосовується відключення черги 3.2"
        self.assertEqual(
            self.scraper.extract_modifications(message),
            [(3.2, "early_start", "18:30")],
        )

    def test_additional_ranges_accept_conjunctions_in_both_lists(self) -> None:
        message = (
            "з 00:00 до 5:00 додатково застосовуються відлючення черги "
            "5.1 та 5.2 і 6.1 та черги 1.1 та 1.2 і 2.1 - з 01:30 до 05:00 ‼️"
        )
        self.assertEqual(
            set(self.scraper.extract_modifications(message)),
            {
                (5.1, "additional", "00:00-05:00"),
                (5.2, "additional", "00:00-05:00"),
                (6.1, "additional", "00:00-05:00"),
                (1.1, "additional", "01:30-05:00"),
                (1.2, "additional", "01:30-05:00"),
                (2.1, "additional", "01:30-05:00"),
            },
        )

    def test_additional_range_accepts_singular_applies_verb(self) -> None:
        message = (
            '📢 Повідомляємо про зміни в ГПВ 03 ГРУДНЯ, за розпорядженням '
            'диспетчерського центру НЕК "Укренерго" з 01:15 до 06:00 '
            "додатково застосовується відлючення черги 1.1, 1.2 та 2.2 ‼️"
        )

        self.assertTrue(self.scraper.is_partial_schedule_update(message))
        self.assertEqual(
            self.scraper.extract_time_range_from_header(message),
            ("01:15", "06:00"),
        )
        self.assertEqual(
            set(self.scraper.extract_modifications(message)),
            {
                (1.1, "additional", "01:15-06:00"),
                (1.2, "additional", "01:15-06:00"),
                (2.2, "additional", "01:15-06:00"),
            },
        )

    def test_additional_range_continuation_with_time_before_queue(self) -> None:
        message = (
            '📢 Повідомляємо про зміни в ГПВ 03 ГРУДНЯ, за розпорядженням '
            'диспетчерського центру НЕК "Укренерго" з 20:00 до 23:00 '
            "додатково застосовується відлючення черги 6.2,! "
            "З  23:00 до 24:00,  черга 3.2 ‼️"
        )

        self.assertEqual(
            set(self.scraper.extract_modifications(message)),
            {
                (6.2, "additional", "20:00-23:00"),
                (3.2, "additional", "23:00-24:00"),
            },
        )

    def test_cancellation_does_not_create_additional_outage(self) -> None:
        cancellation = "скасовано відключення черги 1.1 - з 12:00 до 14:00"
        self.assertEqual(
            self.scraper.extract_modifications(cancellation),
            [(1.1, "cancel", "12:00-14:00")],
        )
        addition = (
            "з 00:00 до 5:00 додатково застосовуються відлючення черги "
            "5.1 та черги 5.2 - з 01:30 до 05:00"
        )
        for message in (
            f"{cancellation}; {addition}",
            f"{addition}; {cancellation}",
        ):
            with self.subTest(message=message):
                self.assertEqual(
                    set(self.scraper.extract_modifications(message)),
                    {
                        (1.1, "cancel", "12:00-14:00"),
                        (5.1, "additional", "00:00-05:00"),
                        (5.2, "additional", "01:30-05:00"),
                    },
                )

    def test_early_start_without_upcoming_slot_leaves_schedule_unchanged(self) -> None:
        slots = ["07:00-09:00", "09:30-10:30"]
        with self.assertLogs(self.scraper.logger, level="WARNING"):
            result = self.scraper.modify_time_slots(
                slots, "early_start", "10:40", "12.11.2026", 2.1
            )
        self.assertEqual(result, slots)

    def test_early_start_without_existing_queue_logs_warning(self) -> None:
        schedules = {"12.11.2026": {}}
        with self.assertLogs(self.scraper.logger, level="WARNING"):
            self.scraper.apply_modifications(
                schedules, {"12.11.2026": {2.1: ["MOD:early_start:10:40"]}}
            )
        self.assertEqual(schedules, {"12.11.2026": {}})


class ExtractAllSchedulesTest(unittest.TestCase):
    def setUp(self) -> None:
        self.scraper = PowercutScraper.__new__(PowercutScraper)
        self.scraper.logger = logging.getLogger(__name__)

    def test_extracts_time_first_outage_announcement(self) -> None:
        message = (
            "📢 Шановні споживачі‼️\n"
            "Повідомляємо про зміни в ГПВ на 12 ЛИСТОПАДА, за розпорядженням "
            'диспетчерського центру НЕК "Укренерго" з 12:30 до 16:00 '
            "відключаються черги: 1.1, 1.2, 2.1, 2.2, 3.1 та 3.2 ‼️"
        )

        self.assertEqual(
            self.scraper.extract_all_schedules(message),
            {
                1.1: ["12:30-16:00"],
                1.2: ["12:30-16:00"],
                2.1: ["12:30-16:00"],
                2.2: ["12:30-16:00"],
                3.1: ["12:30-16:00"],
                3.2: ["12:30-16:00"],
            },
        )

    def test_time_first_announcements_accept_i_conjunction(self) -> None:
        for verb in ("застосовуються відключення", "відключаються"):
            with self.subTest(verb=verb):
                message = f"з 12:30 до 16:00 {verb} черги: 1.1 і 1.2"
                self.assertEqual(
                    self.scraper.extract_all_schedules(message),
                    {1.1: ["12:30-16:00"], 1.2: ["12:30-16:00"]},
                )

    def test_early_start_message_has_no_empty_schedule_entries(self) -> None:
        message = (
            "Повідомляємо про зміни в ГПВ на 12 ЛИСТОПАДА, "
            "з 10:40 додатково застосовуються черга 2.1"
        )
        self.assertEqual(self.scraper.extract_all_schedules(message), {})
        self.assertEqual(
            self.scraper.extract_modifications(message),
            [(2.1, "early_start", "10:40")],
        )

    def test_extracts_bare_queue_number_lines_format(self) -> None:
        message = (
            "📢 Шановні споживачі! 17 ЛИСТОПАДА з 00:00 до 24:00 діятимуть наступні черги:\n\n"
            "1.1\n00:00-01:00\n04:30-11:30\n15:00-22:00\n"
            "3.1\n00:00-04:30\n08:00-15:00\n18:30-24:00\n"
            "Попереджаємо, що протягом доби графік може змінюватися‼️"
        )
        self.assertEqual(
            self.scraper.extract_all_schedules(message),
            {
                1.1: ["00:00-01:00", "04:30-11:30", "15:00-22:00"],
                3.1: ["00:00-04:30", "08:00-15:00", "18:30-24:00"],
            },
        )


if __name__ == "__main__":
    unittest.main()
