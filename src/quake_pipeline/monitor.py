"""Freshness check for scheduled runs: is the warehouse up to date, with no holes?"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

from .config import Settings
from .db import fetch_one
from .warehouse import connect


@dataclass
class Freshness:
    expected_latest: date
    latest_loaded: date | None
    lag_days: int | None
    missing_in_window: list[date] = field(default_factory=list)
    last_success_at: datetime | None = None
    max_lag_days: int = 1

    @property
    def ok(self) -> bool:
        return (
            self.lag_days is not None
            and self.lag_days <= self.max_lag_days
            and not self.missing_in_window
        )


def check_freshness(
    settings: Settings, today: date, *, max_lag_days: int = 1, window_days: int = 7
) -> Freshness:
    """Compare loaded partitions with what a daily schedule should have produced by `today`.

    - lag: days between yesterday (UTC) and the newest loaded partition;
    - holes: days in the trailing `window_days` up to yesterday that were never loaded
      successfully (a failed partition that no later run repaired).
    """
    expected = today - timedelta(days=1)
    window = [expected - timedelta(days=offset) for offset in range(window_days - 1, -1, -1)]
    con = connect(settings)
    try:
        latest = fetch_one(con, "SELECT max(event_date) FROM partitions")[0]
        loaded = {
            row[0]
            for row in con.execute(
                "SELECT event_date FROM partitions WHERE event_date BETWEEN ? AND ?",
                [window[0], window[-1]],
            ).fetchall()
        }
        last_success = fetch_one(
            con, "SELECT max(finished_at) FROM pipeline_runs WHERE status = 'success'"
        )[0]
    finally:
        con.close()
    return Freshness(
        expected_latest=expected,
        latest_loaded=latest,
        lag_days=None if latest is None else (expected - latest).days,
        missing_in_window=[day for day in window if day not in loaded],
        last_success_at=last_success,
        max_lag_days=max_lag_days,
    )
