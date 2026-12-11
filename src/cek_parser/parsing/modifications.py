"""Extraction of schedule modifications (prolongation, early start, additional, cancel)."""

from __future__ import annotations

import logging
import re

from ..timeutils import normalize_end_time
from ..types import Modification
from .schedules import extract_queue_numbers

# Queue list joined by commas, spaces or the conjunctions "та" / "і"
_JOINED_QUEUES = r"((?:[\d.,\s]|\b(?:та|і)\b)+)"

_PROLONG_PATTERN = re.compile(
    r"до\s(\d{2}:\d{2})\sподовжен[оа]\s+(?:відключення\s+)?(?:під)?(?:черг|груп)[аиуіоє]?\s+"
    + _JOINED_QUEUES,
    re.IGNORECASE,
)

_PROLONG_PATTERN_2 = re.compile(
    r"подовжується\s+(?:відключення\s+)?(?:під)?(?:черг|груп)[аиуіоє]?\s+([\d.,\sіта]+?)\s+до\s+(\d{2}:\d{2})",
    re.IGNORECASE,
)

_PROLONG_PATTERN_4 = re.compile(
    r"(?:під)?(?:черг|груп)[аиуіоє]?\s+([\d.,\sіта]+?)\s+подовжен[аоі]\s+до\s+(\d{2}:\d{2})",
    re.IGNORECASE,
)

_PROLONG_PATTERN_3 = re.compile(
    r",\s*(?:під)?(?:черг|груп)[аиуіоє]?\s+([\d.,\sіта]+?)\s+до\s+(\d{2}:\d{2})",
    re.IGNORECASE,
)

_ADDITIONAL_PATTERN_1 = re.compile(
    r"з\s(\d{2}:\d{2})(?:\s(?:по|до)\s(\d{2}:\d{2}))?\s+додатково\s+(?:застосовуватиметься|застосовується|застосовуватимуться|застосовуватимується|застосовуватимється)\s+(?:відключення\s+)?(?:під)?(?:черг|груп)[аиуіоє]?\s+([\d.,\sіта]+)",
    re.IGNORECASE,
)

_EARLY_START_PATTERN = re.compile(
    r"з\s+(\d{2}:\d{2})\s+додатково\s+"
    r"(?:застосовуються\s+(?:відключення\s+)?|"
    r"застосовується\s+відлючення\s+)"
    r"(?:під)?(?:черг|груп)[аиуіоє]?\s*:?\s*"
    r"([\d.,\sіта]+)",
    re.IGNORECASE,
)

_ADDITIONAL_PATTERN_2 = re.compile(
    r"під(?:черг|груп)[аиуіоє]*\s+([\d.]+)\s+(?:додатково\s+)?(?:застосовуватиметься|застосовується|застосовуватимуться|застосовуватимується|застосовуватимється)?\s*з\s+(\d{2}:\d{2})(?:\s+(?:по|до)\s+(\d{2}:\d{2}))?",
    re.IGNORECASE,
)

_CLOCK = r"\d{1,2}:\d{2}"

_QUEUE_WORD = r"(?:під)?(?:черг|груп)[а-яіїєґ]*"

_QUEUE_LIST = (
    r"\d\.\d\b(?:\s*(?:,\s*(?:(?:та|і)\s+)?|"
    r"(?:та|і)\s+)\d\.\d\b)*"
)

_ADDITIONAL_PATTERN_3 = re.compile(
    rf"з\s+({_CLOCK})\s+(?:по|до)\s+({_CLOCK})\s+додатково\s+"
    rf"(?:застосовується|застосовуються)\s+"
    rf"(?:від\w*ення\s+)?{_QUEUE_WORD}\s+"
    rf"({_QUEUE_LIST})",
    re.IGNORECASE,
)

_CONTINUATION_PATTERN = re.compile(
    rf"\s*,?\s*(?:(?:та|і)\s+)?{_QUEUE_WORD}\s+({_QUEUE_LIST})"
    rf"\s*[-–—]\s*з\s+({_CLOCK})\s+(?:по|до)\s+({_CLOCK})",
    re.IGNORECASE,
)

_RANGE_FIRST_CONTINUATION_PATTERN = re.compile(
    rf"\s*[,;!]*\s*(?:з\s+)?({_CLOCK})\s+(?:по|до)\s+({_CLOCK})"
    rf"\s*,?\s*{_QUEUE_WORD}\s*:?\s*({_QUEUE_LIST})",
    re.IGNORECASE,
)

_CANCEL_PATTERN = re.compile(
    # Queue list may join numbers with commas, spaces or the conjunctions "та" / "і";
    # an optional window ("з 18:00 до 20:00") names exactly what is cancelled
    r"скасован[оа]\s+(?:відключення\s+)?(?:під)?(?:черг|груп)[аиуіоє]?\s+"
    + _JOINED_QUEUES
    + rf"(?:[-–—,]?\s*з\s+({_CLOCK})\s+(?:до|по)\s+({_CLOCK}))?",
    re.IGNORECASE,
)


def _pad_clock(clock: str) -> str:
    """``9:00`` -> ``09:00``."""
    hours, minutes = clock.split(":")
    return f"{int(hours):02d}:{minutes}"


def extract_modifications(message: str, logger: logging.Logger) -> list[Modification]:
    """Extract modifications from a message.

    Returns:
        ``(queue_number, modification_type, time)`` tuples where the type is one of
        ``prolong``, ``early_start``, ``additional``, ``cancel``.
    """
    modifications: list[Modification] = []

    # Pattern for prolongation variant 1: "до 13:00 подовжено відключення підчерги 2.1" or "до 13:00 подовжено відключення підгрупи 2.1"
    for match in _PROLONG_PATTERN.finditer(message):
        time = match.group(1)
        queues_str = match.group(2)
        # Extract all queue numbers from the string
        queue_numbers = extract_queue_numbers(queues_str)
        for queue in queue_numbers:
            modifications.append((queue, "prolong", time))
            logger.info(f"Found prolongation for queue {queue} until {time}")

    # Pattern for prolongation variant 2: "подовжується відключення підчерг 1.2 та 2.2 до 22:00" or "подовжується відключення підгруп 1.2 та 2.2 до 22:00"
    # This handles the format where queues are listed first, then the time
    for match in _PROLONG_PATTERN_2.finditer(message):
        queues_str = match.group(1)
        time = match.group(2)
        # Extract all queue numbers from the string (handles "1.2 та 2.2" which means "1.2 and 2.2")
        queue_numbers = extract_queue_numbers(queues_str)
        for queue in queue_numbers:
            modifications.append((queue, "prolong", time))
            logger.info(f"Found prolongation for queue {queue} until {time}")

    # Pattern for prolongation variant 4: "черга 2.2 подовжена до 22:00"
    for match in _PROLONG_PATTERN_4.finditer(message):
        for queue in extract_queue_numbers(match.group(1)):
            modifications.append((queue, "prolong", match.group(2)))
            logger.info(f"Found prolongation for queue {queue} until {match.group(2)}")

    # Pattern for prolongation variant 3: Continuation after comma ", підчерг 3.1 та 3.2 до 24:00"
    # This handles messages like: "подовжується відключення підчерг 1.2 та 2.2 до 22:00, підчерг 3.1 та 3.2 до 24:00"
    # where the second part doesn't repeat the verb
    for match in _PROLONG_PATTERN_3.finditer(message):
        # Only process if this appears in a prolongation context (check if "подовжується" is in the message)
        if "подовжується" in message.lower() or "подовжено" in message.lower():
            queues_str = match.group(1)
            time = match.group(2)
            # Extract all queue numbers from the string
            queue_numbers = extract_queue_numbers(queues_str)
            for queue in queue_numbers:
                modifications.append((queue, "prolong", time))
                logger.info(f"Found prolongation (continuation) for queue {queue} until {time}")

    # Pattern for additional outage: handles multiple word orders
    # Pattern 1: "з 06:00 до 09:00 додатково застосовуватиметься відключення підчерг 1.1, 1.2 та 3.1" or "з 06:00 до 09:00 додатково застосовуватиметься відключення підгруп 1.1, 1.2 та 3.1"
    # Pattern 2: "відключення підчерг 2.2 додатково застосовуватимується з 00:00 до 05:30" or "відключення підгруп 2.2 додатково застосовуватимується з 00:00 до 05:30"
    # (from 06:00 to 09:00 additionally applied outage of subqueues 1.1, 1.2 and 3.1)
    # Supports verb forms: застосовуватиметься, застосовується, застосовуватимуться, застосовуватимується, застосовуватимється

    # Pattern 1: Time first

    for match in _ADDITIONAL_PATTERN_1.finditer(message):
        start_time = match.group(1)
        end_time = match.group(2) if match.group(2) else None
        queues_str = match.group(3)

        # Extract all queue numbers from the string (handles "1.1, 1.2 та 3.1" which means "1.1, 1.2 and 3.1")
        queue_numbers = extract_queue_numbers(queues_str)

        for queue in queue_numbers:
            # If there's an end time, this is a new outage slot, not just early start
            if end_time:
                modifications.append((queue, "additional", f"{start_time}-{end_time}"))
                logger.info(
                    f"Found additional outage for queue {queue} from {start_time} to {end_time}"
                )
            else:
                modifications.append((queue, "early_start", start_time))
                logger.info(f"Found early start for queue {queue} at {start_time}")

    for match in _EARLY_START_PATTERN.finditer(message):
        start_time, queues_str = match.groups()
        for queue in extract_queue_numbers(queues_str):
            modifications.append((queue, "early_start", start_time))
            logger.info(f"Found early start for queue {queue} at {start_time}")

    # Pattern 2: Queue first - "відключення підчерг 2.2 додатково застосовуватимується з 00:00 до 05:30" or "відключення підгруп 2.2 додатково застосовуватимується з 00:00 до 05:30"
    # Also handles: "підчерги 3.2 з 02:00 до 05:00" or "підгрупи 3.2 з 02:00 до 05:00" (continuation after comma)
    # More flexible pattern to handle various word forms and whitespace

    for match in _ADDITIONAL_PATTERN_2.finditer(message):
        queues_str = match.group(1)
        start_time = match.group(2)
        end_time = match.group(3) if match.group(3) else None

        # Extract all queue numbers from the string (handles "1.1, 1.2 та 3.1" which means "1.1, 1.2 and 3.1")
        queue_numbers = extract_queue_numbers(queues_str)

        for queue in queue_numbers:
            # If there's an end time, this is a new outage slot, not just early start
            if end_time:
                modifications.append((queue, "additional", f"{start_time}-{end_time}"))
                logger.info(
                    f"Found additional outage for queue {queue} from {start_time} to {end_time}"
                )
            else:
                modifications.append((queue, "early_start", start_time))
                logger.info(f"Found early start for queue {queue} at {start_time}")

    # Format with multiple queue lists and hours without a leading zero.
    for match in _ADDITIONAL_PATTERN_3.finditer(message):
        start_time = match.group(1).zfill(5)
        end_time = match.group(2).zfill(5)
        end_time = normalize_end_time(start_time, end_time)
        time_range = f"{start_time}-{end_time}"
        for queue in extract_queue_numbers(match.group(3)):
            modifications.append((queue, "additional", time_range))
            logger.info(f"Found additional outage for queue {queue} from {time_range}")
        position = match.end()
        while continuation := _CONTINUATION_PATTERN.match(message, position):
            start_time = continuation.group(2).zfill(5)
            end_time = continuation.group(3).zfill(5)
            end_time = normalize_end_time(start_time, end_time)
            time_range = f"{start_time}-{end_time}"
            for queue in extract_queue_numbers(continuation.group(1)):
                modifications.append((queue, "additional", time_range))
                logger.info(f"Found additional outage for queue {queue} from {time_range}")
            position = continuation.end()

        while continuation := _RANGE_FIRST_CONTINUATION_PATTERN.match(message, position):
            start_time = continuation.group(1).zfill(5)
            end_time = continuation.group(2).zfill(5)
            end_time = normalize_end_time(start_time, end_time)
            time_range = f"{start_time}-{end_time}"
            for queue in extract_queue_numbers(continuation.group(3)):
                modifications.append((queue, "additional", time_range))
                logger.info(f"Found additional outage for queue {queue} from {time_range}")
            position = continuation.end()

    # Pattern for cancellation: "скасовано відключення черги 3.1" or "скасовано відключення групи 3.1"
    for match in _CANCEL_PATTERN.finditer(message):
        queues_str, window_start, window_end = match.groups()
        queue_numbers = extract_queue_numbers(queues_str)
        if window_start and window_end:
            # "скасовано ... черги 3.1 з 18:00 до 20:00": exactly that window
            start = _pad_clock(window_start)
            window = f"{start}-{normalize_end_time(start, _pad_clock(window_end))}"
        else:
            window = None
        for queue in queue_numbers:
            # Without a window the slot is chosen by the posting time (see the scraper)
            modifications.append((queue, "cancel", window or "00:00"))
            logger.info(
                f"Found cancellation for queue {queue}" + (f" ({window})" if window else "")
            )

    return modifications
