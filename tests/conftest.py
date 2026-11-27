"""Synthetic USGS-shaped fixtures. No test touches the network."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

import pytest

from quake_pipeline.config import Settings


def ms(ts: str) -> int:
    """'2026-10-01T12:00:00' (UTC) -> epoch milliseconds."""
    return int(datetime.fromisoformat(ts).replace(tzinfo=UTC).timestamp() * 1000)


def feature(
    event_id: str,
    time: str,
    *,
    updated: str | None = None,
    mag: float | None = 4.2,
    lat: float = 36.0,
    lon: float = 141.0,
    depth: float | None = 30.0,
    place: str | None = "45 km E of Iwaki, Japan",
    event_type: str = "earthquake",
    **overrides,
) -> dict:
    props = {
        "mag": mag,
        "place": place,
        "time": ms(time),
        "updated": ms(updated or time),
        "tz": None,
        "url": f"https://earthquake.usgs.gov/earthquakes/eventpage/{event_id}",
        "felt": None,
        "status": "reviewed",
        "tsunami": 0,
        "sig": 271,
        "net": "us",
        "code": event_id[2:],
        "nst": 40,
        "dmin": 1.2,
        "rms": 0.8,
        "gap": 90,
        "magType": "mb",
        "type": event_type,
        "title": f"M {mag} - {place}",
    }
    props.update(overrides)
    return {
        "type": "Feature",
        "properties": props,
        "geometry": {"type": "Point", "coordinates": [lon, lat, depth]},
        "id": event_id,
    }


def payload(*features: dict) -> bytes:
    doc = {
        "type": "FeatureCollection",
        "metadata": {"count": len(features), "status": 200},
        "features": list(features),
    }
    return json.dumps(doc).encode()


class FakeSource:
    """Stands in for the USGS API: maps a UTC day to a payload (empty by default)."""

    def __init__(self, days: dict[date, bytes] | None = None):
        self.days = dict(days or {})
        self.calls: list[date] = []

    def __call__(self, day: date, settings: Settings, **_kwargs: object) -> bytes:
        self.calls.append(day)
        value = self.days.get(day, payload())
        if isinstance(value, Exception):
            raise value
        return value


@pytest.fixture
def settings(tmp_path) -> Settings:
    return Settings(data_dir=tmp_path / "data")
