#!/usr/bin/env python3
"""Графік відключень для однієї черги на 2 дати (gpv-<черга>-emergency.png).

Тонка обгортка над ``cek_parser.images.group`` (збережена для CI та імпортів).
"""

import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from cek_parser.constants import DEFAULT_IMAGES_DIR as OUT_DIR
from cek_parser.constants import DEFAULT_OUT_DIR as JSON_DIR  # noqa: F401
from cek_parser.images.data import load_document
from cek_parser.images.group import generate_group_images, list_groups, main


class DataProcessor:
    """Сумісний інтерфейс для старого коду та тестів."""

    @staticmethod
    def get_groups_from_data(data: dict[str, Any]) -> list[str]:
        return list_groups(data)


def generate_from_json(json_path: Any) -> None:
    """Зображення для всіх черг з JSON файлу (у ``OUT_DIR``)."""
    generate_group_images(load_document(Path(json_path)), Path(OUT_DIR))


if __name__ == "__main__":
    sys.exit(main())
