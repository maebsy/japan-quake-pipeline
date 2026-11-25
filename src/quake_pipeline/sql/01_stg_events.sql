-- One row per event. A revised origin time can move an event across midnight UTC, so the
-- same event_id may sit in two daily partitions; the most recently updated version wins.
CREATE OR REPLACE VIEW stg_events AS
SELECT *
FROM events
QUALIFY row_number() OVER (
    PARTITION BY event_id
    ORDER BY updated_at DESC, event_date DESC
) = 1;
