"""``out/cek.json`` is consumed by third parties: its shape and location must not change.

``tests/data/cek_contract_sample.json`` is a copy of the published file; the generated
document must have exactly the same structure (keys, key order, value types).
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from cek_parser.cli import build_parser
from cek_parser.constants import DEFAULT_OUT_DIR, PROJECT_ROOT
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

SAMPLE = json.loads(
    (Path(__file__).parent / "data" / "cek_contract_sample.json").read_text("utf-8")
)


def shape(value: Any, depth: int = 3) -> Any:
    """Keys (in order) and value types, ignoring the data inside ``fact.data``."""
    if isinstance(value, dict) and depth:
        return {key: shape(item, depth - 1) for key, item in value.items()}
    return type(value).__name__


def generate() -> dict[str, Any]:
    label = ukrainian_date(kyiv_today())
    session = FakeSession(page(message_widget(full_schedule_text(label), hours_ago(2))))
    scraper = PowercutScraper("https://t.me/s/x", logger=LOGGER, session=session)  # type: ignore[arg-type]
    return scraper.generate_json(scraper.scrape_messages())


def test_top_level_keys_and_order_are_unchanged() -> None:
    assert list(generate()) == list(SAMPLE)


def test_sections_have_the_published_shape() -> None:
    generated = generate()
    for section in ("lastUpdated", "lastUpdateStatus", "meta", "regionAffiliation", "regionId"):
        assert shape(generated[section]) == shape(SAMPLE[section]), section
    assert list(generated["fact"]) == list(SAMPLE["fact"])
    assert list(generated["preset"]) == list(SAMPLE["preset"])
    assert generated["preset"]["sch_names"] == SAMPLE["preset"]["sch_names"]
    assert generated["preset"]["time_zone"] == SAMPLE["preset"]["time_zone"]
    assert generated["preset"]["time_type"] == SAMPLE["preset"]["time_type"]
    assert generated["preset"]["days"] == SAMPLE["preset"]["days"]


def test_fact_data_has_the_published_layout() -> None:
    generated = generate()
    sample_day = next(iter(SAMPLE["fact"]["data"].values()))
    for timestamp, day in generated["fact"]["data"].items():
        assert re.fullmatch(r"\d{10}", timestamp)
        assert list(day) == list(sample_day)  # GPV1.1 ... GPV6.2 in the same order
        for hours in day.values():
            assert list(hours) == [str(i) for i in range(1, 25)]
    assert isinstance(generated["fact"]["today"], int)
    assert re.fullmatch(r"\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}", generated["fact"]["update"])
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T[\d:.]+Z", generated["lastUpdated"])


def test_serialization_style_is_unchanged() -> None:
    """Pretty-printed, 2-space indent, non-ASCII kept as is (what the CLI writes)."""
    text = json.dumps(generate(), ensure_ascii=False, indent=2)
    assert '"regionAffiliation": "Дніпо' not in text  # sanity: no accidental typo
    assert '"regionAffiliation": "Дніпро та обл."' in text
    assert "\\u" not in text


def test_default_output_path_is_out_cek_json() -> None:
    assert build_parser().parse_args([]).output == "out/cek.json"
    assert DEFAULT_OUT_DIR == PROJECT_ROOT / "out"


def test_cli_flags_used_by_the_workflow_are_accepted() -> None:
    args = build_parser().parse_args(
        [
            "--url",
            "https://t.me/s/cek_info",
            "--output",
            "out/cek.json",
            "--region",
            "dnipro",
            "--log-level",
            "DEBUG",
        ]
    )
    assert (args.url, args.output, args.region, args.log_level) == (
        "https://t.me/s/cek_info",
        "out/cek.json",
        "dnipro",
        "DEBUG",
    )
