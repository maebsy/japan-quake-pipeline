# Data dictionary

All times are UTC unless the column name says `jst` (Japan Standard Time, UTC+9, no daylight
saving time). Grain is the meaning of one row.

## Silver

### `events` (DuckDB) and `lake/events/event_date=YYYY-MM-DD/events.parquet`

Grain: one validated event as returned for one UTC day. During a revision that moves an
event across midnight UTC, the same `event_id` can sit in two days; `stg_events` resolves
that.

| Column | Type | Meaning |
|---|---|---|
| `event_date` | DATE | UTC partition day the row was loaded for |
| `event_id` | VARCHAR | USGS event id, for example `us6000rtdt` |
| `event_time` | TIMESTAMP | origin time (UTC) |
| `updated_at` | TIMESTAMP | last time USGS updated the event; the revision marker |
| `latitude`, `longitude` | DOUBLE | epicentre, degrees |
| `depth_km` | DOUBLE | hypocentre depth in km (USGS can report small negative values) |
| `magnitude` | DOUBLE | magnitude; nullable |
| `mag_type` | VARCHAR | magnitude type, for example `mb`, `mww` |
| `place` | VARCHAR | USGS place label |
| `event_type` | VARCHAR | `earthquake`, `explosion`, … |
| `review_status` | VARCHAR | `automatic` or `reviewed` |
| `tsunami_flag` | INTEGER | 1 if USGS flagged the event for tsunami information |
| `significance` | INTEGER | USGS significance score |
| `network` | VARCHAR | contributing network (`us` = USGS NEIC) |
| `n_stations` | INTEGER | stations used to locate the event; nullable |
| `azimuthal_gap` | DOUBLE | largest azimuthal gap between stations, degrees; nullable |
| `rms` | DOUBLE | travel-time residual, seconds; nullable |

### `partitions`

Grain: one loaded UTC day. Only successful loads write here.

| Column | Type | Meaning |
|---|---|---|
| `event_date` | DATE | UTC day |
| `rows_loaded` | INTEGER | valid rows stored for the day |
| `rows_rejected` | INTEGER | rows quarantined in the last successful load |
| `source_max_updated` | TIMESTAMP | latest `updated_at` among the day's rows |

### `quarantine/events/event_date=YYYY-MM-DD/rejected.parquet`

Grain: one rejected row. It has the staging columns plus `reject_reason`:
`null_<column>`, `latitude_out_of_range`, `longitude_out_of_range`, `depth_out_of_range` or
`magnitude_out_of_range`. The file is removed when a later load of the day is clean.

## Gold (DuckDB tables, exported to `marts/<table>.parquet`)

### `stg_events` (view)

Grain: one row per `event_id`, the most recently updated version across all partitions.

### `fct_events`

Grain: one event.

| Column | Type | Meaning |
|---|---|---|
| `event_id` | VARCHAR | USGS event id (unique; model test) |
| `event_time_utc`, `event_time_jst` | TIMESTAMP | origin time in UTC and JST |
| `event_date_jst` | DATE | JST calendar date |
| `updated_at` | TIMESTAMP | last USGS update |
| `latitude`, `longitude`, `depth_km`, `magnitude`, `mag_type`, `place` | — | as in `events` |
| `magnitude_band` | VARCHAR | `unknown`, `M<3`, `M3`, `M4`, `M5`, `M6+` (M3 means 3.0 ≤ M < 4.0) |
| `depth_class` | VARCHAR | `shallow (<70 km)`, `intermediate (70-300 km)`, `deep (>=300 km)` |
| `place_region` | VARCHAR | text after the last comma of `place` (named-event suffix removed), else the whole label |
| `event_type`, `review_status`, `significance`, `network` | — | as in `events` |
| `tsunami_flag` | BOOLEAN | `tsunami_flag = 1` |

### `agg_daily_activity`

Grain: one JST date that touches at least one loaded UTC day. Earthquakes only.

| Column | Type | Meaning |
|---|---|---|
| `event_date_jst` | DATE | JST date |
| `is_complete_day` | BOOLEAN | both UTC days covering this JST date (D−1 and D) are loaded |
| `n_events` | BIGINT | earthquakes (0 when none) |
| `n_m4_plus`, `n_m5_plus` | BIGINT | earthquakes with M ≥ 4 and M ≥ 5 |
| `max_magnitude` | DOUBLE | largest magnitude; null on days without events |
| `avg_depth_km` | DOUBLE | mean depth, rounded to 0.1 km |
| `largest_event_id`, `largest_event_place` | VARCHAR | largest event; ties broken by origin time, then id |

### `agg_monthly_magnitude_depth`

Grain: JST month × `magnitude_band` × `depth_class`, earthquakes only. `n_events` (BIGINT).
Months at the edge of the loaded range are partial.

### `agg_monthly_region`

Grain: JST month × `place_region`, earthquakes only. `n_events`, `n_m4_plus` (BIGINT),
`max_magnitude` (DOUBLE).

## Run metadata (not fingerprinted)

### `pipeline_runs`

Grain: one CLI invocation. It records `run_id`, `command`, start and finish times,
`duration_ms` and `status` (`success`, `partial` or `failed`), plus partitions requested,
succeeded and failed, `models_ms` and `error`.

### `partition_loads`

Grain: one day in one run.

| Column | Meaning |
|---|---|
| `run_id`, `event_date`, `source` | the run, the UTC day, and where the payload came from (`api` or `raw`) |
| `started_at`, `extract_ms`, `load_ms` | timing |
| `rows_fetched`, `rows_in_window`, `rows_out_of_window`, `rows_rejected`, `rows_loaded` | row counts through the load |
| `rows_new`, `rows_changed`, `rows_deleted` | compared with the stored version of the day: ids not stored before, ids whose `updated_at` changed, and ids no longer returned |
| `status`, `checks` (JSON), `error` | outcome and every check result |

### `model_test_results`

Grain: one model test in one run. It records `run_id`, `test_name`, `failing_rows` and
`status`.
