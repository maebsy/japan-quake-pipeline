"""Pipeline settings. Everything that varies between environments lives here."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

USGS_QUERY_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
# The FDSN event service refuses queries that would return more than this many events.
USGS_MAX_EVENTS = 20_000


@dataclass(frozen=True)
class BBox:
    """Approximate bounding box around the Japanese archipelago.

    It also covers parts of neighbouring seas and countries (Korea, Kuril Islands,
    north-east Taiwan); the `place_region` column keeps the USGS place label so
    those can be filtered downstream.
    """

    min_lat: float = 24.0
    max_lat: float = 46.0
    min_lon: float = 122.0
    max_lon: float = 150.0


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    bbox: BBox = field(default_factory=BBox)
    user_agent: str = "japan-quake-pipeline/0.1"
    # Daily runs re-process this many trailing days so late USGS revisions are picked up.
    lookback_days: int = 7
    # ...and also re-process the single day this many days old. USGS reviews land late:
    # see README "Measured results" for the revision-lag distribution behind these ages.
    revisit_days: tuple[int, ...] = (100, 180)
    # A partition fails when rejected rows exceed max(1, ratio * rows_in_window).
    max_reject_ratio: float = 0.05
    # Concurrent API requests during extract; loading stays sequential. Requests from all
    # workers share one rate limit. 4 workers without a limit were answered with HTTP 429.
    fetch_workers: int = 2
    max_requests_per_second: float = 2.0
    http_timeout_s: float = 30.0
    http_retries: int = 5
    rate_limit_backoff_s: float = 10.0
    max_backoff_s: float = 60.0

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw" / "events"

    @property
    def lake_dir(self) -> Path:
        return self.data_dir / "lake" / "events"

    @property
    def quarantine_dir(self) -> Path:
        return self.data_dir / "quarantine" / "events"

    @property
    def marts_dir(self) -> Path:
        return self.data_dir / "marts"

    @property
    def warehouse_path(self) -> Path:
        return self.data_dir / "warehouse.duckdb"


def load_settings(data_dir: str | Path | None = None) -> Settings:
    resolved = Path(data_dir or os.environ.get("QUAKE_DATA_DIR", "data"))
    user_agent = os.environ.get("QUAKE_USER_AGENT", Settings.user_agent)
    return Settings(data_dir=resolved, user_agent=user_agent)
