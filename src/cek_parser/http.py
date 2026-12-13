"""HTTP access to the Telegram channel page."""

from __future__ import annotations

import logging

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .constants import REQUEST_TIMEOUT_SECONDS, USER_AGENT


def create_session_with_retries(
    retries: int = 3,
    backoff_factor: float = 0.5,
    status_forcelist: tuple[int, ...] = (500, 502, 503, 504, 429),
) -> requests.Session:
    """HTTP session with retry logic and a browser-like User-Agent."""
    session = requests.Session()
    retry_strategy = Retry(
        total=retries,
        backoff_factor=backoff_factor,
        status_forcelist=status_forcelist,
        allowed_methods=["GET", "HEAD"],
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    session.headers.update({"User-Agent": USER_AGENT})
    return session


def fetch_page(session: requests.Session, url: str, logger: logging.Logger) -> bytes:
    """Download ``url`` and return the body; raises ``Exception`` on failure."""
    try:
        response = session.get(url, timeout=REQUEST_TIMEOUT_SECONDS)
        response.raise_for_status()
    except requests.exceptions.Timeout:
        logger.error(f"Timeout while fetching {url}")
        raise Exception(f"Request timeout after {REQUEST_TIMEOUT_SECONDS} seconds") from None
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to fetch webpage: {e}")
        raise Exception(f"Failed to fetch webpage: {e}") from e
    return response.content
