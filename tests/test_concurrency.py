import threading
import time
from datetime import date

import pytest
from conftest import FakeSource, feature, payload

from quake_pipeline.extract import ExtractError
from quake_pipeline.pipeline import date_range, run_partitions
from quake_pipeline.warehouse import connect, file_fingerprints, table_fingerprints

DAYS = date_range(date(2026, 10, 1), date(2026, 10, 6))


def make_source() -> FakeSource:
    return FakeSource(
        {
            day: payload(
                *(
                    feature(f"us{day.day}{i}", f"{day.isoformat()}T{i + 1:02d}:00:00")
                    for i in range(day.day % 3 + 1)
                )
            )
            for day in DAYS
        }
    )


class SlowFirstSource:
    """Earlier days answer later, so concurrent fetches finish out of date order."""

    def __init__(self, inner: FakeSource):
        self.inner = inner
        self.lock = threading.Lock()
        self.finished: list[date] = []
        self.max_in_flight = 0
        self._in_flight = 0

    def __call__(self, day, settings):
        with self.lock:
            self._in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self._in_flight)
        time.sleep(0.02 * (len(DAYS) - DAYS.index(day)))
        result = self.inner(day, settings)
        with self.lock:
            self._in_flight -= 1
            self.finished.append(day)
        return result


def fingerprint(settings):
    con = connect(settings)
    try:
        return table_fingerprints(con), file_fingerprints(settings)
    finally:
        con.close()


def test_concurrent_fetch_gives_identical_outputs(tmp_path):
    from quake_pipeline.config import Settings

    sequential = Settings(data_dir=tmp_path / "seq")
    concurrent = Settings(data_dir=tmp_path / "par")
    run_partitions(sequential, DAYS, command="backfill", fetch=make_source(), workers=1)
    source = SlowFirstSource(make_source())
    summary = run_partitions(concurrent, DAYS, command="backfill", fetch=source, workers=4)

    assert summary.status == "success"
    assert source.max_in_flight > 1  # requests really overlapped
    assert source.finished != DAYS  # ...and finished out of order
    assert [p.event_date for p in summary.partitions] == DAYS  # but loaded in date order
    seq_tables, seq_files = fingerprint(sequential)
    par_tables, par_files = fingerprint(concurrent)
    assert seq_tables == par_tables
    assert seq_files == par_files


def test_concurrent_extract_errors_are_recorded_per_day(settings):
    source = make_source()
    source.days[DAYS[2]] = ExtractError("2026-10-03: HTTP 503")
    summary = run_partitions(settings, DAYS, command="backfill", fetch=source, workers=3)
    assert summary.status == "partial"
    assert [p.event_date for p in summary.failed] == [DAYS[2]]
    con = connect(settings)
    try:
        rows = con.execute(
            "SELECT event_date, status, source FROM partition_loads ORDER BY event_date"
        ).fetchall()
    finally:
        con.close()
    assert [r[1] for r in rows] == ["success", "success", "failed", "success", "success", "success"]
    assert {r[2] for r in rows} == {"api"}


def test_workers_must_be_positive(settings):
    with pytest.raises(ValueError, match="workers"):
        run_partitions(settings, DAYS, command="run", fetch=make_source(), workers=0)
