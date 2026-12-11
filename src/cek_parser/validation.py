"""Structural validation of the generated JSON document."""

from __future__ import annotations

import logging

from .constants import HOUR_STATES
from .types import Document


def validate_json_structure(data: Document, logger: logging.Logger) -> bool:
    """Validate JSON structure before saving.

    Args:
        data: JSON data for validation
        logger: Logger for output messages; validation errors and warnings are
            logged here with details.

    Returns:
        True if structure is valid, False otherwise.
    """
    try:
        # Check required fields
        required_fields = [
            "regionId",
            "lastUpdated",
            "fact",
            "preset",
            "lastUpdateStatus",
            "meta",
        ]
        for field in required_fields:
            if field not in data:
                logger.error(f"Missing required field: {field}")
                return False

        # Check fact structure
        if "data" not in data["fact"]:
            logger.error("Missing 'data' in fact section")
            return False

        # Check that there is at least one date with data
        if not data["fact"]["data"]:
            logger.warning("No schedule data in fact section")
            # This is a warning, but not a critical error

        # Check structure of each date
        for timestamp, date_data in data["fact"]["data"].items():
            if not isinstance(date_data, dict):
                logger.error(f"Invalid data structure for timestamp {timestamp}")
                return False

            # Check that there is at least one queue
            if not date_data:
                logger.warning(f"No queue data for timestamp {timestamp}")
                continue

            # Check queue structure
            for queue_key, queue_data in date_data.items():
                if not queue_key.startswith("GPV"):
                    logger.error(f"Invalid queue key format: {queue_key}")
                    return False

                if not isinstance(queue_data, dict):
                    logger.error(f"Invalid queue data structure for {queue_key}")
                    return False

                # Check that data exists for all 24 hours
                for hour in range(1, 25):
                    if str(hour) not in queue_data:
                        logger.error(f"Missing hour {hour} in queue {queue_key}")
                        return False

                    # Check valid values
                    if queue_data[str(hour)] not in HOUR_STATES:
                        logger.error(
                            f"Invalid value '{queue_data[str(hour)]}' for hour {hour} "
                            f"in queue {queue_key}"
                        )
                        return False

        logger.debug("JSON structure validation passed")
        return True

    except Exception as e:
        logger.error(f"JSON validation error: {e}", exc_info=True)
        return False
