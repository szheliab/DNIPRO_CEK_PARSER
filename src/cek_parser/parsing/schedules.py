"""Extraction of outage schedules (time slots per queue) from message text."""

from __future__ import annotations

import re

from ..timeutils import normalize_end_time

_PATTERN = re.compile(
    r"(\d\.\d)\W*(?:черг|груп)[аиі]:\s*((?:\W+з\s\d{2}:\d{2}\s(?:по|до)\s\d{2}:\d{2};?)+)",
    re.IGNORECASE,
)

_SCHEDULES_PATTERN = re.compile(r"з\s(\d{2}:\d{2})\s(?:по|до)\s(\d{2}:\d{2})")

_OLD_PATTERN = re.compile(
    r"з\s(\d{2}:\d{2})\s(?:по|до)\s(\d{2}:\d{2});?\sвідключа[ює]ться*([0-9\sтаі,.;:!?]*(?:черг|груп)[аиі])+",
    re.IGNORECASE,
)

_APPLIED_PATTERN = re.compile(
    r"з\s(\d{2}:\d{2})\s(?:по|до)\s(\d{2}:\d{2}),?\s+застосовуються\s+(?:від[а-яіїє]*ення\s+)?(?:під)?(?:черг|груп)[аиуіоє]?\s*:?\s*([\d.,\sтаі]+)",
    re.IGNORECASE,
)

_OUTAGE_PATTERN = re.compile(
    r"з\s(\d{2}:\d{2})\s(?:по|до)\s(\d{2}:\d{2})\s+"
    r"відключа\w*ся\s+(?:під)?(?:черг|груп)[а-яіїєґ]*\s*:?\s*"
    r"([\d.,\sтаі]+)",
    re.IGNORECASE,
)


def extract_queue_numbers(text: str) -> list[float]:
    """Extract queue numbers as floats (decimal ones only: 1.1, 2.1 - not 1, 2, 3).

    Word boundaries avoid matching fragments such as ``0.1`` from ``10.1``.
    """
    return [float(q) for q in re.findall(r"\b\d\.\d\b", text)]


def extract_all_schedules(message: str) -> dict[float, list[str]]:
    """Extract time slots for every queue mentioned in ``message``.

    Returns:
        Mapping queue number -> slots, e.g. ``{1.1: ["07:00-10:00"], 3.1: ["14:00-18:00"]}``.
    """
    schedules_by_queue: dict[float, list[str]] = {}

    # Pattern: "3.1 черга: з 07:00 до 10:00; з 14:00 до 18:00" or "3.1 група: з 07:00 до 10:00; з 14:00 до 18:00"
    # Only decimal numbers (with dot), not simple integers
    # Pattern: \d\.\d matches exactly X.Y format (single digit before and after dot)

    for match in _PATTERN.finditer(message):
        queue_info = match.group(1)
        try:
            queue_number = float(queue_info)
        except ValueError:
            continue

        if queue_number not in schedules_by_queue:
            schedules_by_queue[queue_number] = []

        schedules_info = _SCHEDULES_PATTERN.finditer(match.group(2))
        for schedule in schedules_info:
            start_time = schedule.group(1)
            end_time = schedule.group(2)
            end_time = normalize_end_time(start_time, end_time)
            schedules_by_queue[queue_number].append(f"{start_time}-{end_time}")

    # Old style schedule matching: "з 07:00 до 10:00 відключається 1, 2, 3.1 черги" or "з 07:00 до 10:00 відключається 1, 2, 3.1 групи"
    # (from 07:00 to 10:00 is disconnected queues 1, 2, 3.1)
    # or "з 07:00 по 10:00 відключається 1, 2, 3.1 черги" or "з 07:00 по 10:00 відключається 1, 2, 3.1 групи"
    matches = _OLD_PATTERN.findall(message)

    if matches:
        for match in matches:
            start_time = match[0]
            end_time = match[1]
            end_time = normalize_end_time(start_time, end_time)
            time_range = f"{start_time}-{end_time}"
            queue_info = match[2]

            # Extract all numbers (including decimals) from queue_info
            queue_numbers = extract_queue_numbers(queue_info)

            for queue_number in queue_numbers:
                if queue_number not in schedules_by_queue:
                    schedules_by_queue[queue_number] = []
                schedules_by_queue[queue_number].append(time_range)

    # Format: "з 22:00 до 24:00 застосовуються відключення черг: 1.1, 1.2" (including typos)
    for match in _APPLIED_PATTERN.finditer(message):
        start_time, end_time = match.group(1), match.group(2)
        end_time = normalize_end_time(start_time, end_time)
        for queue_number in extract_queue_numbers(match.group(3)):
            schedules_by_queue.setdefault(queue_number, []).append(f"{start_time}-{end_time}")

    # Format: "з 12:30 до 16:00 відключаються черги: 1.1, 1.2 та 2.1"
    for match in _OUTAGE_PATTERN.finditer(message):
        start_time, end_time, queues_text = match.groups()
        end_time = normalize_end_time(start_time, end_time)
        time_range = f"{start_time}-{end_time}"
        for queue_number in extract_queue_numbers(queues_text):
            schedules_by_queue.setdefault(queue_number, []).append(time_range)

    # New style schedule matching for today's format: "📌 1.1 з 15:00 по 22:00"
    # (📌 1.1 from 15:00 to 22:00)
    # Find all queue blocks (only decimal numbers like 1.1, 2.1, not integers)
    # Pattern: \d\.\d matches exactly X.Y format (single digit before and after dot)
    queue_blocks = re.findall(
        r"📌\s*(\d\.\d)(.*?)(?=📌|$)",
        message,
        re.IGNORECASE | re.DOTALL,
    )
    for queue_info, block in queue_blocks:
        try:
            queue_number = float(queue_info)
            if queue_number not in schedules_by_queue:
                schedules_by_queue[queue_number] = []
            # Find all time slots in this block
            time_slots = re.findall(
                r"з\s(\d{2}:\d{2})\s(?:по|до)\s(\d{2}:\d{2})", block, re.IGNORECASE
            )
            for start_time, end_time in time_slots:
                end_time = normalize_end_time(start_time, end_time)
                schedules_by_queue[queue_number].append(f"{start_time}-{end_time}")
        except ValueError:
            continue

    # "Черга X.X" or "Група X.X" format: Works with any emoji or bullet (🔹, 📌, -, •, etc.)
    # Example: "🔹 Черга 1.1\n10:00-12:00\n14:00-20:00" or "🔹 Група 1.1\n10:00-12:00\n14:00-20:00"
    # Pattern matches "Черга" or "Група" keyword followed by queue number, regardless of prefix emoji
    # Matches until next "Черга"/"Група", "Попереджаємо", or end of message
    # Pattern: \d\.\d matches exactly X.Y format (word boundaries removed to handle HTML without spaces)
    cherga_queue_blocks = re.findall(
        r"(?:Черга|Група)\s*(\d\.\d)(.*?)(?=(?:Черга|Група)|Попереджаємо|$)",
        message,
        re.IGNORECASE | re.DOTALL,
    )
    for queue_info, block in cherga_queue_blocks:
        try:
            queue_number = float(queue_info)
            if queue_number not in schedules_by_queue:
                schedules_by_queue[queue_number] = []
            # Find all time slots in format HH:MM-HH:MM (without "з" and "до" keywords)
            time_slots = re.findall(r"(\d{2}:\d{2})-(\d{2}:\d{2})", block)
            for start_time, end_time in time_slots:
                end_time = normalize_end_time(start_time, end_time)
                schedules_by_queue[queue_number].append(f"{start_time}-{end_time}")
        except ValueError:
            continue

    # Format without keywords: "1.1\n00:00-01:00\n04:30-11:30" (queue number alone on a line)
    bare_blocks = re.findall(
        r"^[ \t]*(\d\.\d)[ \t]*\r?\n((?:[ \t]*\d{2}:\d{2}-\d{2}:\d{2}[ \t]*(?:\r?\n|$))+)",
        message,
        re.MULTILINE,
    )
    for queue_info, block in bare_blocks:
        queue_number = float(queue_info)
        for start_time, end_time in re.findall(r"(\d{2}:\d{2})-(\d{2}:\d{2})", block):
            end_time = normalize_end_time(start_time, end_time)
            schedules_by_queue.setdefault(queue_number, []).append(f"{start_time}-{end_time}")

    # Видалити дублікати з кожної черги / Remove duplicates from each queue
    for queue_num in list(schedules_by_queue):
        # Use dict.fromkeys() to preserve order while removing duplicates
        schedules_by_queue[queue_num] = list(dict.fromkeys(schedules_by_queue[queue_num]))
        if not schedules_by_queue[queue_num]:
            del schedules_by_queue[queue_num]

    return schedules_by_queue
