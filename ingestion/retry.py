"""Exponential backoff with jitter for transient DB, HTTP, and SDK failures."""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import psycopg
import requests

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})


# The Databricks SDK also retries some transient errors internally; listing them here covers any that surface.
def _load_databricks_retryable_errors() -> tuple[type[BaseException], ...]:
    try:
        from databricks.sdk import errors as dbx_errors
    except ImportError:
        return ()
    candidates = ("TooManyRequests", "TemporarilyUnavailable", "InternalError", "DeadlineExceeded")
    loaded: list[type[BaseException]] = []
    for name in candidates:
        cls = getattr(dbx_errors, name, None)
        if isinstance(cls, type) and issubclass(cls, BaseException):
            loaded.append(cls)
    return tuple(loaded)


DATABRICKS_RETRYABLE_ERRORS: tuple[type[BaseException], ...] = _load_databricks_retryable_errors()


def _utc_now() -> datetime:
    return datetime.now(UTC)


class TransientError(RuntimeError):
    """Explicit transient error (with optional HTTP status code and Retry-After seconds)."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retry_after = retry_after


def _extract_status_code(exc: BaseException) -> int | None:
    status = getattr(exc, "status_code", None)
    if isinstance(status, int):
        return status
    response = getattr(exc, "response", None)
    if response is not None:
        resp_status = getattr(response, "status_code", None)
        if isinstance(resp_status, int):
            return resp_status
    return None


def _parse_retry_after_value(raw: object) -> float | None:
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int | float):
        return float(raw) if raw >= 0 else None
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        try:
            parsed = float(text)
            return parsed if parsed >= 0 else None
        except ValueError:
            pass
        try:
            retry_dt = parsedate_to_datetime(text)
        except (TypeError, ValueError):
            return None
        if retry_dt.tzinfo is None:
            retry_dt = retry_dt.replace(tzinfo=UTC)
        now = _utc_now()
        if now.tzinfo is None:
            now = now.replace(tzinfo=UTC)
        return max(0.0, (retry_dt - now).total_seconds())
    return None


def _extract_retry_after(exc: BaseException) -> float | None:
    for attr in ("retry_after", "retry_after_secs"):
        direct = _parse_retry_after_value(getattr(exc, attr, None))
        if direct is not None:
            return direct
    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", None) if response is not None else None
    if isinstance(headers, Mapping):
        for key, value in headers.items():
            if str(key).lower() == "retry-after":
                return _parse_retry_after_value(value)
    return None


def is_retryable_exception(exc: BaseException) -> bool:
    """Return True for transient network/DB/SDK errors and HTTP 429/5xx responses."""
    if isinstance(exc, TransientError):
        return exc.status_code is None or exc.status_code in RETRYABLE_STATUS_CODES
    if DATABRICKS_RETRYABLE_ERRORS and isinstance(exc, DATABRICKS_RETRYABLE_ERRORS):
        return True
    if isinstance(
        exc,
        psycopg.OperationalError
        | psycopg.InterfaceError
        | requests.ConnectionError
        | requests.Timeout
        | TimeoutError
        | ConnectionError,
    ):
        return True
    status_code = _extract_status_code(exc)
    return status_code in RETRYABLE_STATUS_CODES


def retry_with_backoff[T](
    fn: Callable[[], T],
    *,
    max_retries: int = 4,
    base_delay: float = 0.5,
    max_delay: float = 30.0,
    operation: str = "operation",
    sleep_fn: Callable[[float], None] = time.sleep,
    rng: random.Random | None = None,
) -> T:
    """Run ``fn`` with exponential backoff + jitter on transient failures."""
    jitter_rng = rng if rng is not None else random.Random()
    attempt = 0

    while True:
        try:
            return fn()
        except Exception as exc:
            if not is_retryable_exception(exc) or attempt >= max_retries:
                raise
            retry_after = _extract_retry_after(exc)
            if retry_after is not None:
                delay = min(max_delay, retry_after)
            else:
                exp_delay = min(max_delay, base_delay * (2**attempt))
                delay = exp_delay + jitter_rng.uniform(0.0, exp_delay * 0.5)
            attempt += 1
            logger.warning(
                "Transient error during %s (attempt %d/%d): %s — retrying in %.2fs",
                operation,
                attempt,
                max_retries,
                exc,
                delay,
            )
            sleep_fn(delay)
