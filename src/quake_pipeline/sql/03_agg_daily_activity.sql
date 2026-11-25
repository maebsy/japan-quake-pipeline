-- Daily earthquake activity per Japan-time (JST) date.
-- A JST day spans two UTC partitions (D-1 15:00 to D 15:00 UTC); is_complete_day is true
-- only when both were loaded. Days with zero events still get a row.
CREATE OR REPLACE TABLE agg_daily_activity AS
WITH loaded AS (
    SELECT event_date FROM partitions
),
jst_days AS (
    SELECT DISTINCT d AS event_date_jst
    FROM (
        SELECT event_date AS d FROM loaded
        UNION ALL
        SELECT CAST(event_date + INTERVAL 1 DAY AS DATE) FROM loaded
    )
),
coverage AS (
    SELECT
        j.event_date_jst,
        (
            j.event_date_jst IN (SELECT event_date FROM loaded)
            AND CAST(j.event_date_jst - INTERVAL 1 DAY AS DATE) IN (SELECT event_date FROM loaded)
        ) AS is_complete_day
    FROM jst_days AS j
),
quakes AS (
    SELECT * FROM fct_events WHERE event_type = 'earthquake'
),
largest AS (
    SELECT event_date_jst, event_id AS largest_event_id, place AS largest_event_place
    FROM quakes
    WHERE magnitude IS NOT NULL
    QUALIFY row_number() OVER (
        PARTITION BY event_date_jst
        ORDER BY magnitude DESC, event_time_utc, event_id
    ) = 1
)
SELECT
    c.event_date_jst,
    c.is_complete_day,
    count(q.event_id)                                   AS n_events,
    count(q.event_id) FILTER (WHERE q.magnitude >= 4)   AS n_m4_plus,
    count(q.event_id) FILTER (WHERE q.magnitude >= 5)   AS n_m5_plus,
    max(q.magnitude)                                    AS max_magnitude,
    round(avg(q.depth_km), 1)                           AS avg_depth_km,
    any_value(l.largest_event_id)                       AS largest_event_id,
    any_value(l.largest_event_place)                    AS largest_event_place
FROM coverage AS c
LEFT JOIN quakes AS q USING (event_date_jst)
LEFT JOIN largest AS l USING (event_date_jst)
GROUP BY c.event_date_jst, c.is_complete_day
ORDER BY c.event_date_jst;
