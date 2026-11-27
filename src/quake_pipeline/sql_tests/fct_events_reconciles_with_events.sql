-- The fact table holds exactly one row per distinct event id in the silver table.
SELECT expected, actual
FROM (
    SELECT
        (SELECT count(DISTINCT event_id) FROM events) AS expected,
        (SELECT count(*) FROM fct_events)              AS actual
)
WHERE expected <> actual
