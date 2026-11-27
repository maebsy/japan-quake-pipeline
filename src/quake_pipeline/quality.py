"""Load-time data-quality checks.

Row-level problems (null keys, out-of-range values) quarantine the row. Batch-level
problems (duplicate ids, too many rejected rows) fail the partition, and a failed
partition is never written, so the previous good version stays in place.
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta

import duckdb

from .config import BBox
from .db import fetch_one

KEY_COLUMNS = ["event_id", "event_time_ms", "updated_ms", "latitude", "longitude", "depth_km"]
DEPTH_RANGE_KM = (-10.0, 800.0)  # USGS reports small negative depths for shallow events
MAGNITUDE_RANGE = (-2.0, 10.0)


@dataclass(frozen=True)
class CheckResult:
    name: str
    status: str  # "pass" | "warn" | "fail"
    observed: int
    detail: str

    def as_dict(self) -> dict:
        return asdict(self)


class QualityError(RuntimeError):
    def __init__(self, checks: list[CheckResult]):
        self.checks = checks
        failed = ", ".join(f"{c.name} ({c.detail})" for c in checks if c.status == "fail")
        super().__init__(f"quality checks failed: {failed}")


def annotate_rows(con: duckdb.DuckDBPyConnection, day: date, bbox: BBox) -> None:
    """Create temp table `stg_checked` from `stg_batch` with a row_status and reject_reason."""
    start = datetime.combine(day, time.min)
    end = start + timedelta(days=1)
    null_cases = "\n".join(f"WHEN {col} IS NULL THEN 'null_{col}'" for col in KEY_COLUMNS)
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE stg_checked AS
        WITH typed AS (
            SELECT *, epoch_ms(event_time_ms) AS event_time, epoch_ms(updated_ms) AS updated_at
            FROM stg_batch
        ), reasons AS (
            SELECT *,
                CASE
                    {null_cases}
                    WHEN event_time < $start OR event_time >= $end THEN 'out_of_window'
                    WHEN latitude NOT BETWEEN $min_lat AND $max_lat THEN 'latitude_out_of_range'
                    WHEN longitude NOT BETWEEN $min_lon AND $max_lon THEN 'longitude_out_of_range'
                    WHEN depth_km NOT BETWEEN $min_depth AND $max_depth THEN 'depth_out_of_range'
                    WHEN magnitude IS NOT NULL AND magnitude NOT BETWEEN $min_mag AND $max_mag
                        THEN 'magnitude_out_of_range'
                END AS reject_reason
            FROM typed
        )
        SELECT *,
            CASE
                WHEN reject_reason IS NULL THEN 'valid'
                WHEN reject_reason = 'out_of_window' THEN 'out_of_window'
                ELSE 'rejected'
            END AS row_status
        FROM reasons
        """,
        {
            "start": start,
            "end": end,
            "min_lat": bbox.min_lat,
            "max_lat": bbox.max_lat,
            "min_lon": bbox.min_lon,
            "max_lon": bbox.max_lon,
            "min_depth": DEPTH_RANGE_KM[0],
            "max_depth": DEPTH_RANGE_KM[1],
            "min_mag": MAGNITUDE_RANGE[0],
            "max_mag": MAGNITUDE_RANGE[1],
        },
    )


def evaluate(
    con: duckdb.DuckDBPyConnection, rows_fetched: int, max_reject_ratio: float
) -> tuple[list[CheckResult], dict[str, int]]:
    """Evaluate batch-level checks on `stg_checked`. Returns (checks, counts)."""
    (in_window, valid, rejected, out_of_window, null_key, out_of_range, null_mag, upd_before) = (
        fetch_one(
            con,
            """
            SELECT
                count(*) FILTER (WHERE row_status <> 'out_of_window'),
                count(*) FILTER (WHERE row_status = 'valid'),
                count(*) FILTER (WHERE row_status = 'rejected'),
                count(*) FILTER (WHERE row_status = 'out_of_window'),
                count(*) FILTER (WHERE reject_reason LIKE 'null_%'),
                count(*) FILTER (WHERE reject_reason LIKE '%_out_of_range'),
                count(*) FILTER (WHERE row_status = 'valid' AND magnitude IS NULL),
                count(*) FILTER (WHERE row_status = 'valid' AND updated_at < event_time)
            FROM stg_checked
            """,
        )
    )
    duplicate_ids = fetch_one(
        con,
        """
        SELECT count(*) FROM (
            SELECT event_id FROM stg_checked
            WHERE row_status <> 'out_of_window' AND event_id IS NOT NULL
            GROUP BY event_id HAVING count(*) > 1
        )
        """,
    )[0]
    reject_limit = max(1, math.floor(max_reject_ratio * in_window))

    checks = [
        CheckResult("schema", "pass", rows_fetched, "all features match the source contract"),
        CheckResult(
            "not_null_keys",
            "warn" if null_key else "pass",
            null_key,
            "rows with a null key column are quarantined",
        ),
        CheckResult(
            "value_ranges",
            "warn" if out_of_range else "pass",
            out_of_range,
            "rows outside the bbox, depth or magnitude ranges are quarantined",
        ),
        CheckResult(
            "unique_event_id",
            "fail" if duplicate_ids else "pass",
            duplicate_ids,
            "event ids that appear more than once in the partition",
        ),
        CheckResult(
            "reject_threshold",
            "fail" if rejected > reject_limit else "pass",
            rejected,
            f"rejected rows must be <= {reject_limit}",
        ),
        CheckResult(
            "null_magnitude",
            "warn" if null_mag else "pass",
            null_mag,
            "valid rows without a magnitude (kept, excluded from magnitude stats)",
        ),
        CheckResult(
            "updated_before_origin",
            "warn" if upd_before else "pass",
            upd_before,
            "valid rows whose updated time is earlier than the origin time",
        ),
    ]
    counts = {
        "rows_fetched": rows_fetched,
        "rows_in_window": in_window,
        "rows_valid": valid,
        "rows_rejected": rejected,
        "rows_out_of_window": out_of_window,
    }
    return checks, counts
