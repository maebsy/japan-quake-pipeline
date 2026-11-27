"""Orchestration: run a set of daily partitions, rebuild models and record run metadata."""

from __future__ import annotations

import json
import shutil
import time
import uuid
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta

import duckdb

from .config import Settings
from .extract import ExtractError, RateLimiter, fetch_day, land_raw, read_raw
from .quality import QualityError
from .schema import SchemaError
from .warehouse import (
    MART_TABLES,
    build_models,
    connect,
    export_marts,
    load_partition,
    run_model_tests,
)

Fetcher = Callable[[date, Settings], bytes]


@dataclass(frozen=True)
class Extracted:
    """Result of the extract step for one day: a payload or the error that prevented it."""

    day: date
    source: str  # "api" or "raw"
    started_at: datetime
    extract_ms: int
    payload: bytes | None = None
    error: ExtractError | None = None


@dataclass
class PartitionResult:
    event_date: date
    status: str
    rows_loaded: int | None = None
    rows_rejected: int | None = None
    rows_new: int | None = None
    rows_changed: int | None = None
    rows_deleted: int | None = None
    error: str | None = None


@dataclass
class RunSummary:
    run_id: str
    command: str
    status: str
    duration_ms: int
    models_ms: int
    partitions: list[PartitionResult] = field(default_factory=list)
    model_tests: list[dict] = field(default_factory=list)

    @property
    def failed(self) -> list[PartitionResult]:
        return [p for p in self.partitions if p.status != "success"]


def utcnow() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def date_range(start: date, end: date) -> list[date]:
    if end < start:
        raise ValueError(f"end date {end} is before start date {start}")
    return [start + timedelta(days=offset) for offset in range((end - start).days + 1)]


def daily_window(
    end: date | None, lookback_days: int, revisit_days: Iterable[int] = ()
) -> list[date]:
    """Days a scheduled run processes: the trailing window [end - lookback + 1, end] plus
    one day at each revisit age (end - n), where late USGS reviews usually land."""
    if lookback_days < 1:
        raise ValueError("lookback_days must be >= 1")
    end = end or (utcnow().date() - timedelta(days=1))
    days = set(date_range(end - timedelta(days=lookback_days - 1), end))
    for age in revisit_days:
        if age < 1:
            raise ValueError("revisit ages must be >= 1")
        days.add(end - timedelta(days=age))
    return sorted(days)


def run_partitions(
    settings: Settings,
    days: Iterable[date],
    *,
    command: str,
    from_raw: bool = False,
    fetch: Fetcher | None = None,
    workers: int = 1,
) -> RunSummary:
    """Load `days` in date order. With workers > 1 the API calls run concurrently, but
    loading stays sequential and in date order, so outputs do not depend on `workers`."""
    days = list(days)
    if fetch is None:
        limiter = RateLimiter(settings.max_requests_per_second)

        def fetch(day: date, settings: Settings) -> bytes:
            return fetch_day(day, settings, limiter=limiter)

    if workers < 1:
        raise ValueError("workers must be >= 1")
    con = connect(settings)
    run_id = uuid.uuid4().hex
    started_at = utcnow()
    t_run = time.perf_counter()
    con.execute(
        "INSERT INTO pipeline_runs (run_id, command, started_at, status, partitions_requested) "
        "VALUES (?, ?, ?, 'running', ?)",
        [run_id, command, started_at, len(days)],
    )
    summary = RunSummary(
        run_id=run_id, command=command, status="running", duration_ms=0, models_ms=0
    )
    try:
        for extracted in _extract_all(days, settings, from_raw, fetch, workers):
            summary.partitions.append(_run_one(con, settings, run_id, extracted))

        t_models = time.perf_counter()
        build_models(con)
        summary.model_tests = run_model_tests(con)
        con.executemany(
            "INSERT INTO model_test_results VALUES (?, ?, ?, ?)",
            [[run_id, t["test"], t["failing_rows"], t["status"]] for t in summary.model_tests],
        )
        failed_tests = [t["test"] for t in summary.model_tests if t["status"] == "fail"]
        # Marts are only published when every model test passes; otherwise the previous
        # export stays in place for consumers.
        if not failed_tests:
            export_marts(con, settings)
        summary.models_ms = _ms_since(t_models)

        n_failed = len(summary.failed)
        if failed_tests or n_failed == len(days):
            summary.status = "failed"
        elif n_failed == 0:
            summary.status = "success"
        else:
            summary.status = "partial"
        errors = [f"{p.event_date}: {p.error}" for p in summary.failed]
        if failed_tests:
            errors.append(f"model tests failed: {', '.join(failed_tests)}; marts not exported")
        error = "; ".join(errors) or None
    except Exception as exc:
        summary.status = "failed"
        error = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        summary.duration_ms = _ms_since(t_run)
        con.execute(
            """
            UPDATE pipeline_runs SET finished_at = ?, duration_ms = ?, status = ?,
                partitions_succeeded = ?, partitions_failed = ?, models_ms = ?, error = ?
            WHERE run_id = ?
            """,
            [
                utcnow(),
                summary.duration_ms,
                summary.status,
                sum(p.status == "success" for p in summary.partitions),
                len(summary.failed),
                summary.models_ms,
                error,
                run_id,
            ],
        )
        con.close()
    return summary


def _extract_one(day: date, settings: Settings, from_raw: bool, fetch: Fetcher) -> Extracted:
    source = "raw" if from_raw else "api"
    started_at = utcnow()
    t_extract = time.perf_counter()
    try:
        if from_raw:
            payload = read_raw(day, settings)
        else:
            payload = fetch(day, settings)
            land_raw(day, payload, settings)  # one file per day, safe from worker threads
    except ExtractError as exc:
        return Extracted(day, source, started_at, _ms_since(t_extract), error=exc)
    return Extracted(day, source, started_at, _ms_since(t_extract), payload=payload)


def _extract_all(
    days: list[date], settings: Settings, from_raw: bool, fetch: Fetcher, workers: int
) -> Iterator[Extracted]:
    """Yield extract results in the order of `days`, fetching up to `workers` at a time."""
    if workers == 1 or from_raw or len(days) < 2:
        for day in days:
            yield _extract_one(day, settings, from_raw, fetch)
        return
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="fetch") as pool:
        # map() keeps input order, so loading below happens in date order.
        yield from pool.map(lambda d: _extract_one(d, settings, from_raw, fetch), days)


def _run_one(
    con: duckdb.DuckDBPyConnection, settings: Settings, run_id: str, extracted: Extracted
) -> PartitionResult:
    day = extracted.day
    load_ms = 0
    counts: dict[str, int] = {}
    checks: list = []
    error = None
    try:
        if extracted.error is not None:
            raise extracted.error
        assert extracted.payload is not None
        t_load = time.perf_counter()
        counts, checks = load_partition(con, day, extracted.payload, settings)
        load_ms = _ms_since(t_load)
        status = "success"
    except QualityError as exc:
        status, error, checks = "failed", str(exc), exc.checks
    except (SchemaError, ExtractError) as exc:
        status, error = "failed", str(exc)

    con.execute(
        """
        INSERT INTO partition_loads (
            run_id, event_date, source, started_at, extract_ms, load_ms, rows_fetched,
            rows_in_window, rows_out_of_window, rows_rejected, rows_loaded, status, checks,
            error, rows_new, rows_changed, rows_deleted
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            run_id,
            day,
            extracted.source,
            extracted.started_at,
            extracted.extract_ms,
            load_ms,
            counts.get("rows_fetched"),
            counts.get("rows_in_window"),
            counts.get("rows_out_of_window"),
            counts.get("rows_rejected"),
            counts.get("rows_loaded"),
            status,
            json.dumps([c.as_dict() for c in checks]),
            error,
            counts.get("rows_new"),
            counts.get("rows_changed"),
            counts.get("rows_deleted"),
        ],
    )
    return PartitionResult(
        event_date=day,
        status=status,
        rows_loaded=counts.get("rows_loaded"),
        rows_rejected=counts.get("rows_rejected"),
        rows_new=counts.get("rows_new"),
        rows_changed=counts.get("rows_changed"),
        rows_deleted=counts.get("rows_deleted"),
        error=error,
    )


def landed_raw_days(settings: Settings) -> list[date]:
    if not settings.raw_dir.exists():
        return []
    days = []
    for folder in settings.raw_dir.glob("event_date=*"):
        if (folder / "events.geojson").exists():
            days.append(date.fromisoformat(folder.name.split("=", 1)[1]))
    return sorted(days)


def reset_outputs(settings: Settings) -> None:
    """Drop derived data (lake, quarantine, marts, warehouse tables). Raw files and run
    metadata are kept, so everything can be rebuilt offline from the landed raw files."""
    for folder in (settings.lake_dir, settings.quarantine_dir, settings.marts_dir):
        if folder.exists():
            shutil.rmtree(folder)
    con = connect(settings)
    try:
        con.execute("DELETE FROM events")
        con.execute("DELETE FROM partitions")
        con.execute("DROP VIEW IF EXISTS stg_events")
        for table in MART_TABLES:
            con.execute(f"DROP TABLE IF EXISTS {table}")
    finally:
        con.close()


def _ms_since(start: float) -> int:
    return round((time.perf_counter() - start) * 1000)
