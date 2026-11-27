-- Bands only take the documented values.
SELECT event_id, magnitude_band, depth_class
FROM fct_events
WHERE magnitude_band NOT IN ('unknown', 'M<3', 'M3', 'M4', 'M5', 'M6+')
   OR depth_class NOT IN ('shallow (<70 km)', 'intermediate (70-300 km)', 'deep (>=300 km)')
