-- Monthly earthquake counts per USGS place region (JST months).
CREATE OR REPLACE TABLE agg_monthly_region AS
SELECT
    CAST(date_trunc('month', event_date_jst) AS DATE)   AS month_jst,
    place_region,
    count(*)                                            AS n_events,
    count(*) FILTER (WHERE magnitude >= 4)              AS n_m4_plus,
    max(magnitude)                                      AS max_magnitude
FROM fct_events
WHERE event_type = 'earthquake'
GROUP BY ALL
ORDER BY ALL;
