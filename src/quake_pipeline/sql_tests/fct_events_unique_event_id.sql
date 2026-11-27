-- Each event appears once in the fact table (stg_events deduplicates across partitions).
SELECT event_id, count(*) AS copies
FROM fct_events
GROUP BY event_id
HAVING count(*) > 1
