-- The partition ledger matches the rows actually stored per UTC day.
SELECT
    coalesce(p.event_date, e.event_date) AS event_date,
    p.rows_loaded,
    e.n_rows
FROM partitions AS p
FULL OUTER JOIN (
    SELECT event_date, count(*) AS n_rows FROM events GROUP BY event_date
) AS e USING (event_date)
WHERE p.event_date IS NULL                       -- rows for a day missing from the ledger
   OR coalesce(e.n_rows, 0) <> p.rows_loaded
