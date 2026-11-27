"""Write docs/analysis-2025.md: SQL questions over the loaded warehouse, with their results.

Every table in the report is produced by the query printed next to it, so the document can
be regenerated and checked: uv run python scripts/report.py [DATA_DIR] [OUT_FILE]
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb

HAVERSINE_KM = """2 * 6371 * asin(sqrt(
        pow(sin(radians(e.latitude - m.latitude) / 2), 2)
        + cos(radians(m.latitude)) * cos(radians(e.latitude))
        * pow(sin(radians(e.longitude - m.longitude) / 2), 2)))"""

SECTIONS: list[dict[str, str]] = [
    {
        "title": "Monthly activity and month-over-month change",
        "question": "How many earthquakes per JST month, how many M5+, and how does each "
        "month compare with the previous one?",
        "notes": "A window function (`lag`) runs over the grouped result. January and "
        "December are partial at the JST edges of the loaded UTC range by a few hours.",
        "sql": """
SELECT
    strftime(month_jst, '%Y-%m')                                        AS month,
    sum(n_events)                                                       AS earthquakes,
    sum(n_events) FILTER (WHERE magnitude_band IN ('M5', 'M6+'))        AS m5_plus,
    sum(n_events) - lag(sum(n_events)) OVER (ORDER BY month_jst)        AS change_vs_prev
FROM agg_monthly_magnitude_depth
WHERE month_jst < DATE '2026-01-01'
GROUP BY month_jst
ORDER BY month_jst""",
    },
    {
        "title": "Aftershocks of the largest earthquake",
        "question": "In the 7 days after the year's largest earthquake, how many events "
        "happened within 150 km of its epicentre, day by day?",
        "notes": "Great-circle distance is computed in SQL (haversine, Earth radius 6371 km). "
        "Day 1 is the first 24 hours after the origin time. The 150 km radius is a simple "
        "choice for this report, not a seismological aftershock definition.",
        "sql": f"""
WITH mainshock AS (
    SELECT * FROM fct_events
    WHERE event_type = 'earthquake'
    ORDER BY magnitude DESC, event_time_utc
    LIMIT 1
),
following AS (
    SELECT
        e.*,
        {HAVERSINE_KM} AS distance_km,
        date_diff('second', m.event_time_utc, e.event_time_utc) / 86400.0 AS days_after
    FROM fct_events AS e, mainshock AS m
    WHERE e.event_time_utc > m.event_time_utc
      AND e.event_time_utc <= m.event_time_utc + INTERVAL 7 DAY
)
SELECT
    floor(days_after)::INTEGER + 1                              AS day,
    count(*) FILTER (WHERE distance_km <= 150)                  AS within_150_km,
    max(magnitude) FILTER (WHERE distance_km <= 150)            AS max_magnitude,
    count(*)                                                    AS anywhere_in_bbox
FROM following
GROUP BY day
ORDER BY day""",
        "context_sql": """
SELECT event_id, magnitude, mag_type, strftime(event_time_jst, '%Y-%m-%d %H:%M') AS jst,
       place, round(depth_km, 1) AS depth_km
FROM fct_events WHERE event_type = 'earthquake'
ORDER BY magnitude DESC, event_time_utc LIMIT 1""",
    },
    {
        "title": "Magnitude-frequency distribution",
        "question": "How many earthquakes were at or above each magnitude, and what slope "
        "does a least-squares line through log10(count) give?",
        "notes": "This mirrors the Gutenberg-Richter relation as a SQL exercise "
        "(`regr_slope`, `regr_r2`). It is not a seismological b-value estimate: the catalog "
        "mixes magnitude types (mb, mww, ...). The fit uses M4.5 to M6.5 only: below M4.5 "
        "the counts grow more slowly than the line predicts (compare "
        "`line_predicts_at_m4_0` with the observed count at 4.0), a sign that the catalog "
        "is incomplete there.",
        "sql": """
WITH thresholds AS (
    SELECT unnest(range(40, 80, 5)) / 10.0 AS min_magnitude
),
counts AS (
    SELECT t.min_magnitude, count(e.event_id) AS at_or_above
    FROM thresholds AS t
    LEFT JOIN fct_events AS e
        ON e.event_type = 'earthquake' AND e.magnitude >= t.min_magnitude
    GROUP BY t.min_magnitude
)
SELECT
    min_magnitude,
    at_or_above,
    CASE WHEN at_or_above > 0 THEN round(log10(at_or_above), 3) END AS log10_count
FROM counts
ORDER BY min_magnitude""",
        "extra_sql": """
WITH thresholds AS (SELECT unnest(range(45, 70, 5)) / 10.0 AS m),
counts AS (
    SELECT t.m, count(e.event_id) AS n
    FROM thresholds AS t
    LEFT JOIN fct_events AS e ON e.event_type = 'earthquake' AND e.magnitude >= t.m
    GROUP BY t.m
)
SELECT round(regr_slope(log10(n), m), 3) AS slope_m4_5_to_m6_5,
       round(regr_r2(log10(n), m), 3)    AS r_squared,
       round(pow(10, regr_intercept(log10(n), m) + regr_slope(log10(n), m) * 4.0))::INTEGER
                                         AS line_predicts_at_m4_0
FROM counts WHERE n > 0""",
    },
    {
        "title": "Depth by region",
        "question": "How deep are earthquakes in each USGS place region?",
        "notes": "Regions with fewer than 5 events are left out.",
        "sql": """
SELECT
    place_region,
    count(*)                                              AS earthquakes,
    round(median(depth_km), 1)                            AS median_depth_km,
    round(quantile_cont(depth_km, 0.9), 1)                AS p90_depth_km,
    count(*) FILTER (WHERE depth_class LIKE 'deep%')      AS deep_300_km_plus
FROM fct_events
WHERE event_type = 'earthquake'
GROUP BY place_region
HAVING count(*) >= 5
ORDER BY earthquakes DESC""",
    },
    {
        "title": "Revision lag by magnitude band",
        "question": "Do larger earthquakes get their last USGS update sooner or later?",
        "notes": "Lag is the last `updated` time minus the origin time, as of the fetch date. "
        "This is the measurement behind the 100- and 180-day revisit windows.",
        "sql": """
SELECT
    magnitude_band,
    count(*)                                                                     AS events,
    round(median(date_diff('second', event_time_utc, updated_at) / 86400.0), 1)  AS median_lag_days,
    round(quantile_cont(date_diff('second', event_time_utc, updated_at) / 86400.0, 0.9), 1)
                                                                                 AS p90_lag_days
FROM fct_events
GROUP BY magnitude_band
ORDER BY magnitude_band""",
    },
    {
        "title": "Busiest days",
        "question": "Which five JST days had the most earthquakes, and what was the largest "
        "event on each?",
        "notes": "From the `agg_daily_activity` mart; complete days only.",
        "sql": """
SELECT event_date_jst, n_events, max_magnitude, largest_event_id, largest_event_place
FROM agg_daily_activity
WHERE is_complete_day
ORDER BY n_events DESC, event_date_jst
LIMIT 5""",
    },
]


def markdown_table(con: duckdb.DuckDBPyConnection, sql: str) -> str:
    cursor = con.execute(sql)
    header = [d[0] for d in cursor.description]
    rows = cursor.fetchall()
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    for row in rows:
        cells = ["" if v is None else str(v) for v in row]
        lines.append("| " + " | ".join(c.replace("|", "\\|") for c in cells) + " |")
    return "\n".join(lines)


def build(con: duckdb.DuckDBPyConnection) -> str:
    total, first, last = con.execute(
        "SELECT count(*), min(event_date), max(event_date) FROM events"
    ).fetchone() or (0, None, None)
    out = [
        "# Analysis of the 2025 data",
        "",
        "Generated by [`scripts/report.py`](../scripts/report.py) from the warehouse built by "
        "[`scripts/measure.sh`](../scripts/measure.sh). Every table below is the output of the "
        "SQL shown with it. "
        f"Input: {total} events in UTC partitions {first} to {last}, "
        "USGS catalog, lat 24-46 / lon 122-150 (U.S. public domain).",
        "",
        "This is a SQL showcase on a small public dataset, not a seismological study.",
        "",
    ]
    for section in SECTIONS:
        out += [f"## {section['title']}", "", f"**Question.** {section['question']}", ""]
        if "context_sql" in section:
            out += [markdown_table(con, section["context_sql"]), ""]
        out += [markdown_table(con, section["sql"]), ""]
        if "extra_sql" in section:
            out += [markdown_table(con, section["extra_sql"]), ""]
        out += [f"*{section['notes']}*", "", "<details><summary>SQL</summary>", "", "```sql"]
        for key in ("context_sql", "sql", "extra_sql"):
            if key in section:
                out += [section[key].strip() + ";", ""]
        out[-1:] = ["```", "", "</details>", ""]
    return "\n".join(out).rstrip() + "\n"


def main() -> None:
    data_dir = Path(sys.argv[1] if len(sys.argv) > 1 else "data")
    target = Path(sys.argv[2] if len(sys.argv) > 2 else "docs/analysis-2025.md")
    con = duckdb.connect(str(data_dir / "warehouse.duckdb"), read_only=True)
    try:
        text = build(con)
    finally:
        con.close()
    target.write_text(text, encoding="utf-8", newline="\n")
    print(f"wrote {target}")


if __name__ == "__main__":
    main()
