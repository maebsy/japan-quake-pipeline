-- Key columns of the fact table are never null.
SELECT event_id
FROM fct_events
WHERE event_id IS NULL
   OR event_time_utc IS NULL
   OR event_date_jst IS NULL
   OR latitude IS NULL
   OR longitude IS NULL
   OR depth_km IS NULL
   OR magnitude_band IS NULL
   OR depth_class IS NULL
   OR place_region IS NULL
