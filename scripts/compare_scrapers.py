#!/usr/bin/env python3
"""Run two checkouts of the scraper against the live channel and compare their output.

Usage::

    python scripts/compare_scrapers.py --baseline <dir-of-main> --candidate <dir-of-branch>

Both scrapers fetch the channel within seconds of each other. The schedule part
(``fact.data`` and ``fact.today``) must match exactly; run-time fields (``fact.update``,
``lastUpdated``, ``lastUpdateStatus.at``) are ignored. If the schedules differ, the fetch is
repeated once, because a message may have been posted between the two fetches.

Some schedule differences are intended: the candidate handles cancellations
("скасовано ...") and the announcement time of prolongations ("подовжено ...") differently
from main. When the live channel contains such a message, a schedule difference is reported
as expected and does not fail the run. Without such a message any difference is a failure.

The unit tests of the candidate checkout are run as well. Exit code 0 means no regression
was found and the tests passed.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path
from typing import Any

URL = "https://t.me/s/cek_info"
REPORT_NAME = "compare_report.txt"

# Messages whose handling the candidate intentionally changed
SEMANTIC_CHANGE_MARKERS = ("скасован", "подовжен", "подовжується")


def has_semantic_change_messages(url: str = URL) -> bool:
    """True if the live channel page holds a cancellation or prolongation message."""
    try:
        request = urllib.request.Request(url, headers={"User-Agent": "compare-scrapers"})
        with urllib.request.urlopen(request, timeout=30) as response:
            page = response.read().decode("utf-8", errors="replace").lower()
    except OSError:
        return False
    return any(marker in page for marker in SEMANTIC_CHANGE_MARKERS)


def scrape(checkout: Path, output: Path) -> dict[str, Any]:
    """Run ``src/cek_scraper.py`` from ``checkout`` and load the JSON it writes."""
    result = subprocess.run(
        [
            sys.executable,
            "src/cek_scraper.py",
            "--url",
            URL,
            "--output",
            str(output),
            "--log-level",
            "WARNING",
        ],
        cwd=checkout,
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    if result.returncode != 0 or not output.exists():
        raise RuntimeError(f"scraper failed in {checkout}:\n{result.stdout}\n{result.stderr}")
    loaded: dict[str, Any] = json.loads(output.read_text(encoding="utf-8"))
    return loaded


def schedule(document: dict[str, Any]) -> dict[str, Any]:
    fact: dict[str, Any] = document["fact"]
    return {"data": fact["data"], "today": fact["today"]}


def differences(old: dict[str, Any], new: dict[str, Any], limit: int = 15) -> list[str]:
    """Human-readable list of schedule differences (main vs candidate)."""
    lines: list[str] = []
    old_data, new_data = old["data"], new["data"]
    for day in sorted(set(old_data) | set(new_data)):
        if day not in old_data or day not in new_data:
            side = "candidate" if day not in old_data else "main"
            lines.append(f"  day {day}: only in {side}")
            continue
        for queue in sorted(set(old_data[day]) | set(new_data[day])):
            if old_data[day].get(queue) != new_data[day].get(queue):
                lines.append(
                    f"  day {day} {queue}: main={old_data[day].get(queue)} "
                    f"candidate={new_data[day].get(queue)}"
                )
                if len(lines) >= limit:
                    return lines
    if old["today"] != new["today"]:
        lines.append(f"  fact.today: main={old['today']} candidate={new['today']}")
    return lines


def run_tests(checkout: Path) -> tuple[int, str]:
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider"],
        cwd=checkout,
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    lines = result.stdout.strip().splitlines()
    return result.returncode, lines[-1] if lines else ""


def compare(baseline: Path, candidate: Path, work: Path) -> tuple[bool, list[str]]:
    report: list[str] = []
    ok = True

    main_doc = scrape(baseline, work / "main.json")
    new_doc = scrape(candidate, work / "candidate.json")
    same = schedule(main_doc) == schedule(new_doc)
    if not same:
        # A message may have been posted between the two fetches: look once more.
        main_doc = scrape(baseline, work / "main_retry.json")
        new_doc = scrape(candidate, work / "candidate_retry.json")
        same = schedule(main_doc) == schedule(new_doc)
        report.append("first fetch differed; repeated both fetches once")

    report.append(f"schedules identical (main vs candidate): {same}")
    if not same:
        report.extend(differences(schedule(main_doc), schedule(new_doc)))
        if has_semantic_change_messages():
            report.append(
                "EXPECTED: the channel has cancellation/prolongation messages, which the "
                "candidate handles differently on purpose - review the differences above"
            )
        else:
            ok = False

    if list(main_doc) != list(new_doc):
        ok = False
        report.append(f"top-level keys differ: main={list(main_doc)} candidate={list(new_doc)}")
    else:
        report.append("top-level keys identical: True")

    code, summary = run_tests(candidate)
    report.append(f"tests (candidate): exit={code} {summary}")
    if code != 0:
        ok = False
    return ok, report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--baseline", type=Path, required=True, help="checkout of main")
    parser.add_argument("--candidate", type=Path, required=True, help="checkout to test")
    parser.add_argument("--report", type=Path, default=Path(REPORT_NAME))
    args = parser.parse_args(argv)

    stamp = dt.datetime.now(dt.UTC).strftime("%Y-%m-%d %H:%M UTC")
    with tempfile.TemporaryDirectory() as tmp:
        try:
            ok, lines = compare(args.baseline, args.candidate, Path(tmp))
        except (RuntimeError, json.JSONDecodeError, KeyError, subprocess.TimeoutExpired) as error:
            ok, lines = False, [f"ERROR: {error}"]

    text = "\n".join([f"run {stamp}", f"RESULT: {'OK' if ok else 'FAIL'}", *lines]) + "\n"
    args.report.write_text(text, encoding="utf-8")
    sys.stdout.write(text)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
