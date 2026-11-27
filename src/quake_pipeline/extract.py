"""Extract: fetch one UTC day of events from the USGS FDSN event API and land it as raw JSON."""

from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

from .config import USGS_MAX_EVENTS, USGS_QUERY_URL, Settings

EMPTY_COLLECTION = b'{"type":"FeatureCollection","metadata":{"count":0},"features":[]}'
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class ExtractError(RuntimeError):
    pass


class RateLimiter:
    """Spaces request starts at least 1 / max_per_second apart, across all threads.

    Added after a 4-worker backfill (365 requests in 54 s) was answered with HTTP 429 by USGS;
    see docs/design.md "Politeness and rate limits".
    """

    def __init__(
        self,
        max_per_second: float,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.min_interval = 0.0 if max_per_second <= 0 else 1.0 / max_per_second
        self._next_start = 0.0
        self._lock = threading.Lock()
        self._clock = clock
        self._sleep = sleep

    def wait(self) -> None:
        if not self.min_interval:
            return
        with self._lock:
            now = self._clock()
            start = max(now, self._next_start)
            self._next_start = start + self.min_interval
        if start > now:
            self._sleep(start - now)


def build_query_url(day: date, settings: Settings) -> str:
    """Query for events whose origin time falls on `day` (UTC).

    The service treats `endtime` as inclusive, so an event at exactly 00:00:00.000 of the
    next day can come back twice; the load step drops rows outside [day, day + 1).
    """
    bbox = settings.bbox
    params = {
        "format": "geojson",
        "starttime": f"{day.isoformat()}T00:00:00",
        "endtime": f"{(day + timedelta(days=1)).isoformat()}T00:00:00",
        "minlatitude": bbox.min_lat,
        "maxlatitude": bbox.max_lat,
        "minlongitude": bbox.min_lon,
        "maxlongitude": bbox.max_lon,
        "orderby": "time-asc",
        "limit": USGS_MAX_EVENTS,
    }
    return f"{USGS_QUERY_URL}?{urllib.parse.urlencode(params)}"


Opener = Callable[..., Any]


def fetch_day(
    day: date,
    settings: Settings,
    *,
    opener: Opener = urllib.request.urlopen,
    sleep: Callable[[float], None] = time.sleep,
    limiter: RateLimiter | None = None,
) -> bytes:
    """Return the raw GeoJSON payload for one day, retrying transient failures.

    429/503 responses honour Retry-After; without it, 429 backs off from
    `rate_limit_backoff_s` (doubling), everything else from 1 s, all capped at `max_backoff_s`.
    """
    url = build_query_url(day, settings)
    request = urllib.request.Request(url, headers={"User-Agent": settings.user_agent})
    last_error: Exception | None = None
    for attempt in range(1, settings.http_retries + 1):
        if limiter is not None:
            limiter.wait()
        try:
            with opener(request, timeout=settings.http_timeout_s) as response:
                status = getattr(response, "status", 200)
                if status == 204:  # FDSN "no data" response
                    return EMPTY_COLLECTION
                payload = response.read()
            _check_payload(payload)
            return payload
        except urllib.error.HTTPError as exc:
            if exc.code == 204:
                return EMPTY_COLLECTION
            if exc.code not in RETRYABLE_STATUS:
                raise ExtractError(f"{day}: HTTP {exc.code} from USGS") from exc
            last_error = exc
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            last_error = exc
        if attempt < settings.http_retries:
            sleep(retry_delay(last_error, attempt, settings))
    raise ExtractError(f"{day}: giving up after {settings.http_retries} attempts: {last_error}")


def retry_delay(error: Exception | None, attempt: int, settings: Settings) -> float:
    """Seconds to wait before retry number `attempt` + 1."""
    if isinstance(error, urllib.error.HTTPError) and error.code in (429, 503):
        retry_after = parse_retry_after(error.headers.get("Retry-After") if error.headers else None)
        if retry_after is not None:
            return min(retry_after, settings.max_backoff_s)
        if error.code == 429:
            return min(settings.rate_limit_backoff_s * 2 ** (attempt - 1), settings.max_backoff_s)
    return min(2.0 ** (attempt - 1), settings.max_backoff_s)


def parse_retry_after(value: str | None, now: datetime | None = None) -> float | None:
    """Retry-After is either delay-seconds or an HTTP date (RFC 9110)."""
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - (now or datetime.now(UTC))).total_seconds())


def _check_payload(payload: bytes) -> None:
    try:
        doc = json.loads(payload)
    except json.JSONDecodeError as exc:
        raise ExtractError(f"response is not JSON: {exc}") from exc
    if not isinstance(doc, dict) or not isinstance(doc.get("features"), list):
        raise ExtractError("response is not a GeoJSON FeatureCollection")
    if len(doc["features"]) >= USGS_MAX_EVENTS:
        raise ExtractError("response hit the USGS event limit; split the time window")


def raw_path(day: date, settings: Settings) -> Path:
    return settings.raw_dir / f"event_date={day.isoformat()}" / "events.geojson"


def land_raw(day: date, payload: bytes, settings: Settings) -> Path:
    """Write the payload atomically, replacing an earlier snapshot of the same day."""
    target = raw_path(day, settings)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".tmp")
    tmp.write_bytes(payload)
    os.replace(tmp, target)
    return target


def read_raw(day: date, settings: Settings) -> bytes:
    path = raw_path(day, settings)
    if not path.exists():
        raise ExtractError(f"{day}: no landed raw file at {path}")
    return path.read_bytes()
