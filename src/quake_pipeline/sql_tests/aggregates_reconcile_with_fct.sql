-- Daily and monthly aggregates add up to the earthquake rows of the fact table.
WITH quakes AS (
    SELECT event_date_jst FROM fct_events WHERE event_type = 'earthquake'
),
per_day AS (
    SELECT event_date_jst, count(*) AS n FROM quakes GROUP BY 1
),
daily_mismatch AS (
    SELECT 'agg_daily_activity' AS model, coalesce(a.event_date_jst, f.event_date_jst) AS key,
           a.n_events AS model_value, coalesce(f.n, 0) AS expected
    FROM agg_daily_activity AS a
    FULL OUTER JOIN per_day AS f USING (event_date_jst)
    WHERE a.event_date_jst IS NULL OR a.n_events <> coalesce(f.n, 0)
),
monthly_totals AS (
    SELECT 'agg_monthly_magnitude_depth' AS model, NULL::DATE AS key,
           (SELECT sum(n_events) FROM agg_monthly_magnitude_depth) AS model_value,
           (SELECT count(*) FROM quakes) AS expected
    UNION ALL
    SELECT 'agg_monthly_region', NULL::DATE,
           (SELECT sum(n_events) FROM agg_monthly_region),
           (SELECT count(*) FROM quakes)
)
SELECT * FROM daily_mismatch
UNION ALL
SELECT * FROM monthly_totals WHERE coalesce(model_value, 0) <> expected
