-- Monthly earthquake counts by magnitude band and depth class (JST months).
-- Months at the edges of the loaded date range are partial.
CREATE OR REPLACE TABLE agg_monthly_magnitude_depth AS
SELECT
    CAST(date_trunc('month', event_date_jst) AS DATE) AS month_jst,
    magnitude_band,
    depth_class,
    count(*)                                          AS n_events
FROM fct_events
WHERE event_type = 'earthquake'
GROUP BY ALL
ORDER BY ALL;
