# Copilot Instructions for Dnipro CEK Parser

## Project Overview
This is a Python project that scrapes electricity outage schedules from Telegram channels for the Dnipro region in Ukraine. It processes the data into JSON and generates visual PNG charts using Pillow.

## Key Components
- `src/cek_parser/`: the implementation (scraper, parsing, merging, JSON document, image renderers).
- `src/cek_scraper.py`: CLI entry point of the scraper (thin wrapper over `cek_parser.cli`).
- `src/gener_im_full.py`: entry point generating full outage schedule images.
- `src/gener_im_1_G.py`: entry point generating images for specific groups and dates.
- `out/cek.json` is consumed by third parties: never change its path or format
  (`tests/test_output_contract.py` guards it).

## Coding Guidelines
- Use Ukrainian comments where appropriate, as the project handles Ukrainian text and dates.
- Handle timezones correctly using `ZoneInfo("Europe/Kyiv")`.
- Use pathlib for path operations.
- Log messages with timestamps in Kyiv timezone.
- Follow PEP 8 style guidelines.
- Use type hints for function parameters and return types.

## Common Patterns
- Date parsing: Use Ukrainian month names mapping to convert to DD.MM format.
- Image generation: Use PIL (Pillow) with specific fonts and layouts for charts.
- Data cleanup: Remove old timestamps based on current Kyiv time.
- Error handling: Use try-except blocks and log exceptions.

## Dependencies
- BeautifulSoup for HTML parsing
- Pillow for image creation
- Requests for HTTP calls

## File Structure
- `src/`: Source code
- `out/`: Generated JSON and images
- `logs/`: Log files
- `requirements.txt`: Python dependencies; `requirements-dev.txt`: ruff, mypy, pytest
- `tests/`: pytest suite (`pytest --cov`; also `ruff check .` and `mypy src`)

## When Modifying Code
- Test with real Telegram channel URLs (ensure compliance with terms of service).
- Verify image outputs match expected layouts.
- Check timezone handling for date calculations.
- Update README.md if adding new features.
