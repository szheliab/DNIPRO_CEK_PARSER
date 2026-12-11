"""Constants shared across the parser."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

KYIV_TZ = ZoneInfo("Europe/Kyiv")

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUT_DIR = PROJECT_ROOT / "out"
DEFAULT_IMAGES_DIR = DEFAULT_OUT_DIR / "images"
DEFAULT_LOG_FILE = PROJECT_ROOT / "logs" / "full_log.log"

DATE_FORMAT = "%d.%m.%Y"
DATETIME_FORMAT = "%d.%m.%Y %H:%M"

DEFAULT_CHANNEL_URL = "https://t.me/s/cek_info"
DEFAULT_REGION = "dnipro"
DEFAULT_OUTPUT = "out/cek.json"
REQUEST_TIMEOUT_SECONDS = 30
LOGGER_NAME = "cek_scraper"

# A message listing at least this many queues is treated as a "full" schedule
# (the Dnipro region has 12 queues); fewer queues means a partial update.
FULL_SCHEDULE_THRESHOLD = 10

EARLY_START_MAX_GAP = timedelta(hours=6)
"""An "early start" moves a slot only if that slot begins at most this long after the new start.

Real announcements move a slot by 45 min - 3.5 h. "з 00:11 додатково застосовується черга 3.1"
(no end time) would otherwise stretch a 10:00 slot back by ten hours.
"""

# All known queues of the Dnipro region; missing ones are filled with "all yes".
ALL_KNOWN_QUEUES = [
    "GPV1.1",
    "GPV1.2",
    "GPV2.1",
    "GPV2.2",
    "GPV3.1",
    "GPV3.2",
    "GPV4.1",
    "GPV4.2",
    "GPV5.1",
    "GPV5.2",
    "GPV6.1",
    "GPV6.2",
]

HOUR_STATES = ("yes", "no", "first", "second", "maybe", "mfirst", "msecond")

MONTHS_UK = {
    "січня": "01",
    "лютого": "02",
    "березня": "03",
    "квітня": "04",
    "травня": "05",
    "червня": "06",
    "липня": "07",
    "серпня": "08",
    "вересня": "09",
    "жовтня": "10",
    "листопада": "11",
    "грудня": "12",
}

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

HOURS_PER_DAY = 24

# Ukrainian month names in the genitive case ("23 грудня"), index 0 == January.
MONTHS_UK_GENITIVE: tuple[str, ...] = tuple(MONTHS_UK)
