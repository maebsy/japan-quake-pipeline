"""DuckDB warehouse: DDL, partition loads, SQL models, Parquet exports and fingerprints."""

from __future__ import annotations

import hashlib
import os
from datetime import date
from importlib import resources
from pathlib import Path

import duckdb

from .config import Settings
from .db import fetch_one
from .quality import QualityError, annotate_rows, evaluate
from .schema import STAGING_COLUMNS, parse_features

DDL = """
CREATE TABLE IF NOT EXISTS events (
    event_date     DATE      NOT NULL,
    event_id       VARCHAR   NOT NULL,
    event_time     TIMESTAMP NOT NULL,
    updated_at     TIMESTAMP NOT NULL,
    latitude       DOUBLE    NOT NULL,
    longitude      DOUBLE    NOT NULL,
    depth_km       DOUBLE    NOT NULL,
    magnitude      DOUBLE,
    mag_type       VARCHAR,
    place          VARCHAR,
    event_type     VARCHAR,
    review_status  VARCHAR,
    tsunami_flag   INTEGER,
    significance   INTEGER,
    network        VARCHAR,
    n_stations     INTEGER,
    azimuthal_gap  DOUBLE,
    rms            DOUBLE
);
CREATE TABLE IF NOT EXISTS partitions (
    event_date          DATE NOT NULL,
    rows_loaded         INTEGER NOT NULL,
    rows_rejected       INTEGER NOT NULL,
    source_max_updated  TIMESTAMP
);
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id                VARCHAR PRIMARY KEY,
    command               VARCHAR,
    started_at            TIMESTAMP,
    finished_at           TIMESTAMP,
    duration_ms           BIGINT,
    status                VARCHAR,
    partitions_requested  INTEGER,
    partitions_succeeded  INTEGER,
    partitions_failed     INTEGER,
    models_ms             BIGINT,
    error                 VARCHAR
);
CREATE TABLE IF NOT EXISTS partition_loads (
    run_id              VARCHAR,
    event_date          DATE,
    source              VARCHAR,
    started_at          TIMESTAMP,
    extract_ms          BIGINT,
    load_ms             BIGINT,
    rows_fetched        INTEGER,
    rows_in_window      INTEGER,
    rows_out_of_window  INTEGER,
    rows_rejected       INTEGER,
    rows_loaded         INTEGER,
    status              VARCHAR,
    checks              JSON,
    error               VARCHAR
);
CREATE TABLE IF NOT EXISTS model_test_results (
    run_id        VARCHAR,
    test_name     VARCHAR,
    failing_rows  BIGINT,
    status        VARCHAR
);
"""

EVENT_COLUMNS = (
    "event_id, event_time, updated_at, latitude, longitude, depth_km, magnitude, mag_type, place, "
    "event_type, review_status, tsunami_flag, significance, network, n_stations, azimuthal_gap, rms"
)

# Columns added after the first release; applied to existing warehouses on connect.
MIGRATIONS = [
    "ALTER TABLE partition_loads ADD COLUMN IF NOT EXISTS rows_new INTEGER",
    "ALTER TABLE partition_loads ADD COLUMN IF NOT EXISTS rows_changed INTEGER",
    "ALTER TABLE partition_loads ADD COLUMN IF NOT EXISTS rows_deleted INTEGER",
]

# Tables whose content must be identical after a re-run over the same data.
OUTPUT_TABLES = [
    "events",
    "partitions",
    "fct_events",
    "agg_daily_activity",
    "agg_monthly_magnitude_depth",
    "agg_monthly_region",
]
MART_TABLES = OUTPUT_TABLES[2:]


def connect(settings: Settings) -> duckdb.DuckDBPyConnection:
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(settings.warehouse_path))
    con.execute("SET TimeZone = 'UTC'")
    con.execute(DDL)
    for statement in MIGRATIONS:
        con.execute(statement)
    return con


def _sql_path(path: Path) -> str:
    return path.resolve().as_posix().replace("'", "''")


def _copy_to_parquet(con: duckdb.DuckDBPyConnection, query: str, target: Path) -> None:
    """Write a query result to Parquet atomically (tmp file + rename)."""
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".parquet.tmp")
    con.execute(f"COPY ({query}) TO '{_sql_path(tmp)}' (FORMAT parquet, COMPRESSION zstd)")
    os.replace(tmp, target)


def lake_path(day: date, settings: Settings) -> Path:
    return settings.lake_dir / f"event_date={day.isoformat()}" / "events.parquet"


def quarantine_path(day: date, settings: Settings) -> Path:
    return settings.quarantine_dir / f"event_date={day.isoformat()}" / "rejected.parquet"


def load_partition(
    con: duckdb.DuckDBPyConnection, day: date, payload: bytes, settings: Settings
) -> tuple[dict[str, int], list]:
    """Validate one day's payload and replace that partition in the lake and the warehouse.

    Raises SchemaError or QualityError without touching stored data when checks fail.
    """
    batch = parse_features(payload)
    columns_ddl = ", ".join(f"{name} {dtype}" for name, dtype in STAGING_COLUMNS)
    con.execute(f"CREATE OR REPLACE TEMP TABLE stg_batch ({columns_ddl})")
    if batch.rows:
        placeholders = ", ".join("?" for _ in STAGING_COLUMNS)
        con.executemany(f"INSERT INTO stg_batch VALUES ({placeholders})", batch.rows)

    annotate_rows(con, day, settings.bbox)
    checks, counts = evaluate(con, batch.rows_fetched, settings.max_reject_ratio)
    if any(c.status == "fail" for c in checks):
        raise QualityError(checks)

    day_literal = f"DATE '{day.isoformat()}'"
    lake_file = lake_path(day, settings)
    _copy_to_parquet(
        con,
        f"SELECT {day_literal} AS event_date, {EVENT_COLUMNS} FROM stg_checked "
        "WHERE row_status = 'valid' ORDER BY event_id",
        lake_file,
    )
    rejected_file = quarantine_path(day, settings)
    if counts["rows_rejected"]:
        _copy_to_parquet(
            con,
            f"SELECT {day_literal} AS event_date, reject_reason, * EXCLUDE (reject_reason, "
            "row_status) FROM stg_checked WHERE row_status = 'rejected' ORDER BY event_id",
            rejected_file,
        )
    elif rejected_file.exists():
        rejected_file.unlink()

    # Delete-insert inside one transaction: re-running a day replaces it, never appends.
    con.execute("BEGIN TRANSACTION")
    try:
        counts.update(_change_counts(con, day, lake_file))
        con.execute("DELETE FROM events WHERE event_date = ?", [day])
        con.execute(
            f"INSERT INTO events SELECT event_date, {EVENT_COLUMNS} "
            f"FROM read_parquet('{_sql_path(lake_file)}')"
        )
        con.execute("DELETE FROM partitions WHERE event_date = ?", [day])
        con.execute(
            "INSERT INTO partitions SELECT ?, count(*), ?, max(updated_at) "
            "FROM events WHERE event_date = ?",
            [day, counts["rows_rejected"], day],
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    counts["rows_loaded"] = fetch_one(
        con, "SELECT rows_loaded FROM partitions WHERE event_date = ?", [day]
    )[0]
    return counts, checks


def _change_counts(con: duckdb.DuckDBPyConnection, day: date, lake_file: Path) -> dict[str, int]:
    """Compare the day's stored version with the new one, using USGS's `updated` time as the
    revision marker: new ids, ids whose `updated` changed, and ids no longer returned."""
    rows_new, rows_changed, rows_deleted = fetch_one(
        con,
        f"""
        WITH old AS (SELECT event_id, updated_at FROM events WHERE event_date = ?),
        new AS (SELECT event_id, updated_at FROM read_parquet('{_sql_path(lake_file)}'))
        SELECT
            count(*) FILTER (WHERE old.event_id IS NULL),
            count(*) FILTER (WHERE old.event_id IS NOT NULL AND new.event_id IS NOT NULL
                             AND old.updated_at <> new.updated_at),
            count(*) FILTER (WHERE new.event_id IS NULL)
        FROM old FULL OUTER JOIN new ON old.event_id = new.event_id
        """,
        [day],
    )
    return {"rows_new": rows_new, "rows_changed": rows_changed, "rows_deleted": rows_deleted}


def _sql_files(folder: str) -> list[tuple[str, str]]:
    sql_dir = resources.files("quake_pipeline").joinpath(folder)
    files = sorted(
        (entry for entry in sql_dir.iterdir() if entry.name.endswith(".sql")),
        key=lambda e: e.name,
    )
    return [(f.name, f.read_text(encoding="utf-8")) for f in files]


def model_files() -> list[tuple[str, str]]:
    return _sql_files("sql")


def model_test_files() -> list[tuple[str, str]]:
    """Each test is a SELECT that returns the offending rows; zero rows means pass."""
    return _sql_files("sql_tests")


def build_models(con: duckdb.DuckDBPyConnection) -> list[str]:
    built = []
    for name, sql in model_files():
        con.execute(sql)
        built.append(name)
    return built


def run_model_tests(con: duckdb.DuckDBPyConnection) -> list[dict]:
    results = []
    for name, sql in model_test_files():
        failing = fetch_one(con, f"SELECT count(*) FROM ({sql.strip().rstrip(';')})")[0]
        results.append(
            {
                "test": name.removesuffix(".sql"),
                "failing_rows": failing,
                "status": "pass" if failing == 0 else "fail",
            }
        )
    return results


def export_marts(con: duckdb.DuckDBPyConnection, settings: Settings) -> list[Path]:
    paths = []
    for table in MART_TABLES:
        target = settings.marts_dir / f"{table}.parquet"
        _copy_to_parquet(con, f"SELECT * FROM {table} ORDER BY ALL", target)
        paths.append(target)
    return paths


def table_fingerprints(con: duckdb.DuckDBPyConnection) -> dict[str, dict]:
    """Row count and an order-independent content hash per output table."""
    result = {}
    for table in OUTPUT_TABLES:
        rows, digest = fetch_one(
            con,
            f"""
            SELECT count(*), coalesce(md5(string_agg(row_text, chr(10) ORDER BY row_text)), '')
            FROM (SELECT CAST(t AS VARCHAR) AS row_text FROM {table} AS t)
            """,
        )
        result[table] = {"rows": rows, "md5": digest}
    return result


def file_fingerprints(settings: Settings) -> dict[str, str]:
    """sha256 of every Parquet file in the lake and the marts, keyed by relative path."""
    result = {}
    for root in (settings.lake_dir, settings.marts_dir):
        if not root.exists():
            continue
        for path in sorted(root.rglob("*.parquet")):
            rel = path.relative_to(settings.data_dir).as_posix()
            result[rel] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result
