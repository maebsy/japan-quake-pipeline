"""Extract: fetch one UTC day of events from the USGS FDSN event API and land it as raw JSON."""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from .config import USGS_MAX_EVENTS, USGS_QUERY_URL, Settings

EMPTY_COLLECTION = b'{"type":"FeatureCollection","metadata":{"count":0},"features":[]}'
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class ExtractError(RuntimeError):
    pass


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
) -> bytes:
    """Return the raw GeoJSON payload for one day, retrying transient failures."""
    url = build_query_url(day, settings)
    request = urllib.request.Request(url, headers={"User-Agent": settings.user_agent})
    last_error: Exception | None = None
    for attempt in range(1, settings.http_retries + 1):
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
            sleep(2 ** (attempt - 1))
    raise ExtractError(f"{day}: giving up after {settings.http_retries} attempts: {last_error}")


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
