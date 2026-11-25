-- Event fact table with Japan-time dates and analysis bands.
CREATE OR REPLACE TABLE fct_events AS
SELECT
    event_id,
    event_time                                   AS event_time_utc,
    event_time + INTERVAL 9 HOUR                 AS event_time_jst,
    CAST(event_time + INTERVAL 9 HOUR AS DATE)   AS event_date_jst,
    updated_at,
    latitude,
    longitude,
    depth_km,
    magnitude,
    mag_type,
    CASE
        WHEN magnitude IS NULL THEN 'unknown'
        WHEN magnitude < 3 THEN 'M<3'
        WHEN magnitude < 4 THEN 'M3'
        WHEN magnitude < 5 THEN 'M4'
        WHEN magnitude < 6 THEN 'M5'
        ELSE 'M6+'
    END                                          AS magnitude_band,
    CASE
        WHEN depth_km < 70 THEN 'shallow (<70 km)'
        WHEN depth_km < 300 THEN 'intermediate (70-300 km)'
        ELSE 'deep (>=300 km)'
    END                                          AS depth_class,
    place,
    -- USGS place labels look like "45 km E of Iwaki, Japan" or "Izu Islands, Japan region";
    -- named events add a suffix ("2025 Aomori Prefecture, Japan Earthquake"). Keep the part
    -- after the last comma, or the whole label when there is none.
    CASE
        WHEN place IS NULL THEN 'unknown'
        WHEN place LIKE '%,%'
            THEN trim(regexp_extract(regexp_replace(place, ' Earthquake$', ''), ',([^,]*)$', 1))
        ELSE place
    END                                          AS place_region,
    event_type,
    review_status,
    tsunami_flag = 1                             AS tsunami_flag,
    significance,
    network
FROM stg_events;
