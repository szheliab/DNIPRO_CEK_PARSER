# Dnipro CEK Parser

Scrapes electricity outage schedules of Dnipro (DTEK/CEK) from the public Telegram channel
[`t.me/s/cek_info`](https://t.me/s/cek_info), writes them to `out/cek.json` and renders PNG
charts. A GitHub Actions workflow refreshes everything every few minutes.

## Features

- Reads outage schedules for all queues (1.1 … 6.2) from the channel page
- Understands several message formats, partial schedule updates, prolongations, early
  starts, additional outages and cancellations
- Custom schedules for whole-number queues (1, 2, 3) and filtering of other cities
- Writes `out/cek.json` (a format used by third-party code - see below)
- Renders per-day and per-queue PNG charts
- Europe/Kyiv time everywhere

## Requirements

- Python 3.14+
- Dependencies in `requirements.txt` (development tools in `requirements-dev.txt`)
- A Cyrillic-capable TrueType font for the images (DejaVu Sans on Linux; set
  `CEK_FONT_PATH` / `CEK_FONT_BOLD_PATH` to use another one)

## Installation

```bash
git clone https://github.com/szheliab/DNIPRO_CEK_PARSER.git
cd DNIPRO_CEK_PARSER
pip install -r requirements.txt
```

## Usage

### Scraping

```bash
python src/cek_scraper.py --url https://t.me/s/cek_info --output out/cek.json --region dnipro
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--url` | `https://t.me/s/cek_info` | channel page |
| `--output` | `out/cek.json` | JSON file; an existing file is updated in place |
| `--region` | `dnipro` | `regionId` in the JSON |
| `--start-date`, `--end-date` | today / tomorrow | `DD.MM.YYYY` range of schedule dates |
| `--log-level` | `DEBUG` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |

### Images

```bash
python src/gener_im_full.py   # out/images/gpv-all-today.png, gpv-all-tomorrow.png
python src/gener_im_1_G.py    # out/images/gpv-<queue>-emergency.png
```

Both scripts use the newest `*.json` in `out/`.

## The `out/cek.json` contract

Other projects read `out/cek.json`, so **its path and format are stable**: top-level keys
(`regionId`, `lastUpdated`, `fact`, `preset`, `lastUpdateStatus`, `meta`,
`regionAffiliation`), `fact.data` keyed by the Unix timestamp of the day's midnight (Kyiv),
queues `GPV1.1` … `GPV6.2` with hours `"1"` … `"24"` and the states `yes`, `no`, `first`,
`second`, `maybe`, `mfirst`, `msecond`. `tests/test_output_contract.py` compares the generated
document with a copy of the published file (`tests/data/cek_contract_sample.json`).

## Project structure

```
src/
├── cek_scraper.py         # entry point of the scraper (CLI)
├── gener_im_full.py       # entry point: all queues for one day
├── gener_im_1_G.py        # entry point: one queue for two days
├── custom_schedule.py     # import path kept for compatibility
└── cek_parser/            # the implementation
    ├── cli.py             # argument parsing, load/validate/save
    ├── scraper.py         # PowercutScraper: fetch -> parse -> merge -> apply
    ├── http.py            # session with retries, page download
    ├── parsing/           # telegram widgets, schedules, modifications, dates, partial updates
    ├── merge.py           # base (full) schedule + partial updates
    ├── modifications_apply.py  # prolong / early start / additional / cancel
    ├── slots.py           # slot merging, per-hour states
    ├── document.py        # JSON document builder (out/cek.json)
    ├── validation.py      # structure checks before saving
    ├── custom_schedule.py # whole-number queues, other-city filter
    └── images/            # shared drawing code + full / per-queue renderers
tests/                     # pytest (also runs the original unittest modules)
.github/workflows/
├── update_schedules.yml   # scrape + render + commit every 7 minutes
├── squash_history.yml     # weekly: collapse git history into one commit
└── tests.yml              # lint, type check, tests on push / PR
```

## Message dates

- A message belongs to the first "<day> <month>" date in its text ("ГПВ 11 ГРУДНЯ"); other
  "<number> <word>" pairs ("через 15 хвилин") are skipped, and so are impossible dates
  ("31 листопада"). Without a date the message belongs to the day it was posted.
- The year is the Kyiv year; a month before the current one means next year.
- The post time takes precedence over these rules: the first date from a day before to
  14 days after the post is used. If there is none, a day number equal to the post day or the
  next one means the month is mistyped ("27 листопада" or "31 листопада" posted the evening
  before 27 or 31 December), and that day is used.
- When the schedule message of a day has scrolled off the channel page, an additional outage
  posted later is added to that day's saved hours in `out/cek.json` instead of replacing them.

## Cancellations

A message like "скасовано відключення черги 3.1" removes the **current** outage slot of that
queue (the one in progress, otherwise the next one) from today's schedule. For other days
nothing is changed.

- Which slot is "current" is decided by the time the message was **posted**, not by the time
  the scraper runs.
- A cancellation only applies when it was posted on the day it refers to. A cancellation
  posted on another day, or with an unknown post time, is ignored.
- A cancellation naming its window ("скасовано відключення черги 3.1 з 18:00 до 20:00")
  removes exactly that window, and also applies when posted the day before.
- A repeated cancellation of the same outage (a repost) changes nothing; it does not
  remove the next outage.
- An ordinary slot ends exclusively: a cancellation posted at 10:00 does not remove the
  `08:00-10:00` slot, but the next one. Slots ending at midnight still count at their end.
- Several queues may be listed with commas or "та"/"і" (for example "черги 1.1 та 1.2").
- Modifications of the same outage are replayed in the order the messages were posted.
- A prolongation posted before its day extends the latest slot that starts before the new
  end (there is no slot in progress yet).

## Weekly history squash

Schedule PNGs are committed every few minutes, so the repository grows quickly.
`squash_history.yml` runs on Sundays (03:00 UTC, or manually via *Run workflow*, with a
`dry_run` option) and replaces the history of the default branch with a single commit that has
the current tree. Notes:

- the branch must allow force pushes (no branch protection rule or ruleset blocking
  non-fast-forward updates);
- the new root commit contains `.github/workflows/*`; if GitHub refuses the push made with
  `GITHUB_TOKEN`, add a repository secret `SQUASH_TOKEN` (fine-grained PAT for this repo with
  Contents and Workflows read/write) and the job will use it. `dry_run` does not push, so it
  cannot reveal this - check the first real run;
- the job waits until no `update_schedules.yml` run is active and pushes with
  `--force-with-lease`, retrying if an update got in first. An update run that was already
  working when the squash landed commits on top of the new history
  (`.github/scripts/push_schedule_update.sh`);
- there is intentionally no backup tag - it would keep the old objects (and the size) alive.
  Existing clones must re-clone or `git fetch && git reset --hard origin/main` afterwards.

GitHub frees the unreachable objects with its own garbage collection, so the reported
repository size drops after some time, not instantly.

## Development

```bash
pip install -r requirements-dev.txt
ruff check . && ruff format --check .
mypy src
pytest --cov
```

## Dependencies

- `requests`, `urllib3`: HTTP with retries
- `beautifulsoup4`: HTML parsing
- `Pillow`: image generation
