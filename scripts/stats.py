"""Read-only summary of a loaded data dir; the source of the README's measured numbers.

usage: uv run python scripts/stats.py [DATA_DIR]
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb


def main(data_dir: Path) -> None:
    con = duckdb.connect(str(data_dir / "warehouse.duckdb"), read_only=True)

    def one(sql: str):
        return con.execute(sql).fetchone()

    def rows(sql: str):
        return con.execute(sql).fetchall()

    print(
        "partitions, events loaded, rows rejected:",
        one("SELECT count(*), sum(rows_loaded), sum(rows_rejected) FROM partitions"),
    )
    print(
        "event types:",
        rows("SELECT event_type, count(*) FROM fct_events GROUP BY 1 ORDER BY 2 DESC"),
    )
    print(
        "event ids in more than one partition:",
        one("SELECT count(*) FROM (SELECT event_id FROM events GROUP BY 1 HAVING count(*) > 1)")[0],
    )
    print(
        "magnitude bands:",
        rows(
            "SELECT magnitude_band, sum(n_events) "
            "FROM agg_monthly_magnitude_depth GROUP BY 1 ORDER BY 1"
        ),
    )
    print(
        "depth classes:",
        rows(
            "SELECT depth_class, sum(n_events) "
            "FROM agg_monthly_magnitude_depth GROUP BY 1 ORDER BY 1"
        ),
    )
    print(
        "regions:",
        rows(
            "SELECT place_region, sum(n_events) FROM agg_monthly_region GROUP BY 1 ORDER BY 2 DESC"
        ),
    )
    print(
        "largest events (id, M, JST, place):",
        rows(
            "SELECT event_id, magnitude, strftime(event_time_jst, '%Y-%m-%d %H:%M'), place "
            "FROM fct_events ORDER BY magnitude DESC, event_time_utc LIMIT 3"
        ),
    )
    print(
        "complete JST days, mean and max events per complete day:",
        one(
            "SELECT count(*), round(avg(n_events), 2), max(n_events) "
            "FROM agg_daily_activity WHERE is_complete_day"
        ),
    )
    print(
        "busiest JST days (date, events, max M):",
        rows(
            "SELECT event_date_jst, n_events, max_magnitude FROM agg_daily_activity "
            "ORDER BY n_events DESC, event_date_jst LIMIT 3"
        ),
    )

    print("revision lag = last USGS update minus origin time, as of the fetch date")
    for days in (7, 30, 60, 90, 100, 180, 365):
        share = one(
            f"SELECT round(100.0 * count(*) FILTER "
            f"(WHERE updated_at <= event_time + INTERVAL {days} DAY) / count(*), 1) FROM events"
        )[0]
        print(f"  last update within {days:>3} days: {share}%")
    p10, p50, p90 = one(
        "SELECT quantile_cont(date_diff('second', event_time, updated_at) / 86400.0, "
        "[0.1, 0.5, 0.9]) FROM events"
    )[0]
    print(f"  lag quantiles (days): p10={p10:.1f} p50={p50:.1f} p90={p90:.1f}")

    print("time per run (command, status, total ms, extract ms, load ms, models ms, partitions):")
    for row in rows(
        "SELECT r.command, r.status, r.duration_ms, sum(l.extract_ms), sum(l.load_ms), "
        "r.models_ms, r.partitions_requested FROM pipeline_runs r "
        "JOIN partition_loads l USING (run_id) "
        "GROUP BY r.run_id, r.command, r.status, r.duration_ms, r.models_ms, "
        "r.partitions_requested, r.started_at ORDER BY r.started_at"
    ):
        print("  ", row)
    print(
        "quality warnings in partition loads:",
        rows(
            "SELECT c->>'name', count(*) FROM partition_loads, "
            "unnest(CAST(checks AS JSON[])) AS t(c) WHERE c->>'status' = 'warn' GROUP BY 1"
        ),
    )

    def size(path: Path) -> int:
        return sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) if path.exists() else 0

    for sub in ("raw", "lake", "quarantine", "marts"):
        print(f"bytes in {sub}/: {size(data_dir / sub)}")
    print(f"bytes in warehouse.duckdb: {(data_dir / 'warehouse.duckdb').stat().st_size}")


if __name__ == "__main__":
    main(Path(sys.argv[1] if len(sys.argv) > 1 else "data"))
