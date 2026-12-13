"""Pure functional HTTP transport with exponential backoff and full jitter.

Implements stateless retry wrappers over `requests.Session` for handling
Meta Graph API rate limits (HTTP 429 and Meta throttling error codes).
"""

from __future__ import annotations

import logging
import random
import time
from typing import Any, Callable, Dict, Optional

import requests

logger = logging.getLogger(__name__)

META_RATE_LIMIT_CODES = frozenset({4, 17, 32, 613, 80004})


class MetaAPIError(Exception):
    """Raised when a Meta Graph API call fails after exhausting retries."""

    def __init__(self, message: str, status_code: Optional[int] = None, error_code: Optional[int] = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code


def compute_backoff_seconds(attempt: int, base_backoff_sec: float = 2.0, cap_sec: float = 60.0) -> float:
    """Pure function computing exponential backoff delay with full jitter."""
    exponential = base_backoff_sec * (2**attempt)
    jitter = random.uniform(0.1, 1.0)
    return min(exponential + jitter, cap_sec)


def execute_graph_request(
    session: requests.Session,
    method: str,
    url: str,
    access_token: str,
    params: Optional[Dict[str, Any]] = None,
    data: Optional[Dict[str, Any]] = None,
    max_retries: int = 5,
    base_backoff_sec: float = 2.0,
    timeout_sec: int = 30,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Dict[str, Any]:
    """Execute an HTTP GET/POST request against Meta Graph API with retry logic."""
    req_params = dict(params or {})
    req_data = dict(data or {})
    upper_method = method.upper()

    if upper_method == "GET":
        if "access_token" not in req_params and "access_token=" not in url:
            req_params["access_token"] = access_token
    else:
        if "access_token" not in req_data:
            req_data["access_token"] = access_token

    for attempt in range(max_retries + 1):
        try:
            response = session.request(
                method=upper_method,
                url=url,
                params=req_params if req_params else None,
                data=req_data if req_data else None,
                timeout=timeout_sec,
            )
            payload: Dict[str, Any] = response.json() if response.content else {}

            if response.status_code == 200 and "error" not in payload:
                return payload

            error_obj = payload.get("error", {})
            error_code = error_obj.get("code")
            error_msg = error_obj.get("message", response.text)

            is_rate_limited = response.status_code == 429 or error_code in META_RATE_LIMIT_CODES
            is_transient_server = 500 <= response.status_code < 600

            if (is_rate_limited or is_transient_server) and attempt < max_retries:
                retry_after = response.headers.get("Retry-After")
                delay = (
                    float(retry_after)
                    if retry_after and retry_after.isdigit()
                    else compute_backoff_seconds(attempt, base_backoff_sec)
                )
                logger.warning(
                    "Transient/throttling error (HTTP %s, Meta code %s). Retrying %d/%d in %.2fs...",
                    response.status_code,
                    error_code,
                    attempt + 1,
                    max_retries,
                    delay,
                )
                sleep_fn(delay)
                continue

            raise MetaAPIError(
                f"Meta Graph API {upper_method} failed: {error_msg}",
                status_code=response.status_code,
                error_code=error_code,
            )

        except (requests.Timeout, requests.ConnectionError) as exc:
            if attempt < max_retries:
                delay = compute_backoff_seconds(attempt, base_backoff_sec)
                logger.warning(
                    "Network error (%s). Retrying %d/%d in %.2fs...",
                    exc.__class__.__name__,
                    attempt + 1,
                    max_retries,
                    delay,
                )
                sleep_fn(delay)
                continue
            raise MetaAPIError(f"Network connection failed after {max_retries} retries: {exc}") from exc

    raise MetaAPIError("Maximum retry attempts exceeded.")
