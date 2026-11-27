# Design notes

## Goal

A small but complete batch pipeline: daily incremental ingestion from a public API, load-time
data-quality checks, a SQL-modelled analytics layer, idempotent re-runs and backfills, and
run metadata you can inspect. The data volume is small on purpose, so the whole thing runs on
a laptop and in a free CI runner. The design choices are the point, not the scale.

## Source

- USGS FDSN event web service, `https://earthquake.usgs.gov/fdsnws/event/1/query`, GeoJSON.
- Filter: a bounding box around Japan (lat 24–46, lon 122–150), all event types and magnitudes.
  The box also covers parts of Korea, the Kuril Islands and north-east Taiwan. `place_region`
  keeps the USGS place label so those can be filtered out.
- License: USGS data is U.S. public domain, and USGS asks for credit. The copyright page does
  not say whether events contributed by non-USGS networks have the same status, so the README
  credits the contributing networks too (the `network` column).
- Behaviour that matters for the design:
  - `endtime` is inclusive, so an event at exactly midnight can come back in two daily windows.
  - Events are revised after they first appear (magnitude, location, review status), and the
    `updated` field changes when they are. Events can also be deleted.
  - One query returns at most 20,000 events. A day in this box is far below that, and the
    extractor fails loudly if a response ever reaches the limit.

## Layers

```
USGS API ──fetch_day──▶ raw/            one JSON file per UTC day, as received (latest snapshot)
                          │
                    parse + schema check (source contract)
                          │
                    row checks ──▶ quarantine/   rejected rows + reason, Parquet
                          │
                          ▼
                       lake/            validated rows, Parquet (zstd), one file per UTC day
                          │  delete-insert of that day, in one transaction
                          ▼
                 warehouse.duckdb       events, partitions          (silver)
                          │  sql/*.sql in file order
                          ▼
                 stg_events → fct_events → agg_* tables             (gold)
                          │
                          ▼
                       marts/           one Parquet file per gold table
```

Run metadata (`pipeline_runs`, `partition_loads`) lives in the same DuckDB file, apart from
the output tables.

## Incremental strategy: partition overwrite with a lookback window

The unit of work is one UTC day. Loading a day always means:

1. fetch the full snapshot of that day from the API and land it in `raw/`;
2. validate it;
3. write the valid rows to that day's Parquet file (temp file, then rename);
4. `DELETE` that day from `events` and `INSERT` it back from the Parquet file, in one
   transaction.

Because a day is always replaced as a whole, re-running it can never duplicate rows, and
events that USGS deleted disappear on the next load of their day. A scheduled `quake run`
re-processes the trailing 7 days (`--lookback`) plus the single days that are 100 and 180 days
old (`--revisit`), which costs two extra API calls per run.

Why the revisit ages: the first full-year load showed that no 2025 event had its last
revision within 60 days of its origin time. USGS's review lands about two to three months
later, so a short lookback alone only ever sees preliminary versions. Days are re-read at the
ages where most final revisions had already happened; the measured distribution is in the
README. Revisions later than 180 days are rare and are caught by an occasional
`quake backfill`.
`quake backfill --start --end` runs the same code path over any range, and
`quake backfill --from-raw` or `quake rebuild` replays landed raw files without the network.

Alternative considered: the API's `updatedafter` parameter returns only changed events, which
is cheaper per run. But it delivers partial days, so the loader would need a merge and a
separate way to detect deletions. With a few kilobytes per day, re-fetching whole days is
cheaper to reason about.

An event whose origin time is revised across midnight UTC can exist in two partitions until
the older day is re-processed. `stg_events` keeps only the most recently updated version of
each `event_id`, so the gold tables never double count it (covered by a test).

## Data-quality checks

| Check | Level | On failure |
|---|---|---|
| `schema`: every expected field present with the expected type (bool is not an int) | batch | partition fails, nothing written |
| `not_null_keys`: id, origin time, updated time, lat, lon, depth | row | row quarantined with a reason |
| `value_ranges`: lat/lon inside the bbox, depth −10..800 km, magnitude −2..10 | row | row quarantined with a reason |
| `unique_event_id` within the day | batch | partition fails |
| `reject_threshold`: rejected rows ≤ max(1, 5% of rows in the window) | batch | partition fails |
| `null_magnitude` | row | kept, reported as a warning |
| `updated_before_origin` | row | kept, reported as a warning |
| out-of-window rows (the inclusive `endtime`) | row | dropped and counted, not an error |

A failed partition keeps its previous good version in the lake and the warehouse. The run
continues with the other days, ends as `partial`, and the CLI exits with code 1, so a
scheduler marks it red. Every check result is stored as JSON in `partition_loads.checks`.

## Model tests

Load-time checks protect the silver layer. They cannot catch a bug in the SQL models. So after
`sql/*.sql` runs, every file in `sql_tests/` runs as well. Each one is a SELECT that returns
the offending rows, in the style of dbt's singular tests:

| Test | Asserts |
|---|---|
| `fct_events_unique_event_id` | one row per event after cross-partition deduplication |
| `fct_events_not_null` | key and derived columns are never null |
| `fct_events_accepted_values` | magnitude bands and depth classes take documented values only |
| `fct_events_reconciles_with_events` | fact rows = distinct event ids in silver |
| `partitions_reconcile_with_events` | the partition ledger matches stored rows per day |
| `aggregates_reconcile_with_fct` | daily and monthly aggregates add up to the fact table |

The results go to `model_test_results`. If any test fails, `export_marts` is skipped, so the
previous Parquet marts stay as the last good published version. The run is recorded as
`failed`, and the CLI exits non-zero. Each test has a unit test that breaks the built tables
in the matching way and checks that the defect is caught.

## Determinism

The target is that identical inputs give byte-identical outputs:

- every Parquet write and every gold table uses an explicit `ORDER BY`;
- output tables contain no load timestamps or run ids; those live only in the metadata tables;
- tie-breaks are explicit (for example, the largest event of the day is ordered by magnitude,
  then origin time, then id);
- `quake fingerprint --files` prints the row count and an order-independent MD5 of every
  output table, plus the SHA-256 of every Parquet file. A run and a re-run are compared with it.

## Observability

- `pipeline_runs`: one row per invocation, with status, duration, partitions requested,
  succeeded and failed, and model build time.
- `partition_loads`: one row per day per run, with rows fetched, in window, out of window,
  rejected and loaded; new, changed and deleted events (see below); extract and load time in
  ms; check results; and the error message.
- `model_test_results`: one row per model test per run.
- `quake runs` prints the latest runs; `--markdown` output goes into the GitHub Actions job
  summary.

### Change tracking

Replacing a whole day is simple but hides what changed. So before the delete-insert, the
stored version of the day is compared with the new one by `event_id`:

- **new**: an id not stored for that day before (first load, or a late arrival);
- **changed**: the id is in both versions and USGS's `updated` time differs;
- **deleted**: the id was stored but is no longer returned (deleted upstream, or moved to
  another day by a revised origin time).

These counts make the revisit windows observable. A scheduled run whose 100-day revisit
reports `changed > 0` is catching exactly the late reviews the window was designed for. If a
revisit keeps reporting zero for weeks, the window can be moved. The new columns are added to
existing warehouses by an idempotent `ALTER TABLE … ADD COLUMN IF NOT EXISTS` on connect.

## Concurrent extract, sequential load

Almost all of a backfill's wall time is waiting on the API. Extract therefore runs on a
thread pool (`--workers`, default 2). All workers share one rate limit (see below). Each worker
fetches one day and lands its raw file, and each day has its own file, so the workers never
write to the same place. `ThreadPoolExecutor.map` returns results in input order, so the
main thread loads days into DuckDB strictly in date order over one connection. DuckDB has a
single writer, and the load order is what makes outputs deterministic. A test makes earlier
days answer later, checks that fetches overlapped and finished out of order, and checks
that the fingerprints equal those of a sequential run. `scripts/measure.sh` does the same
comparison on real data: the full run uses `--workers 1`, the re-run uses the default.

## Politeness and rate limits

The first concurrent version used 4 workers and no rate limit. In the measurement on
2026-11-27 ([log](measurements/2026-11-27-rate-limited/log.txt)), the 4-worker re-run made
365 requests in 54 s, about 6.7 per second. The next run, a few seconds later, got HTTP 429
(Too Many Requests) on all 9 requests. The old retry policy (3 attempts, 1 s and 2 s apart)
gave up quickly. The responses carried no `Retry-After` header, and the API still answered 429
several minutes later. The run failed loudly and stored data was untouched: failed days keep
their last good version, and the fingerprints still matched. But the client was impolite.

Changes made in response:

- a `RateLimiter` shared by all workers spaces request starts at least 1/N seconds apart
  (`max_requests_per_second`, default 2);
- the default worker count dropped from 4 to 2;
- 429 and 503 responses honour `Retry-After` (seconds or HTTP date). Without it, a 429 backs
  off for 10, 20, 40 and then 60 s (capped), with 5 attempts in total. Other transient errors
  back off for 1, 2, 4 … s.

The USGS pages that were read publish no numeric limit, so 2 requests per second is a
conservative choice, not a documented quota.

## Freshness

A run can succeed and still leave the warehouse stale, for example when the schedule stops
firing or a failed day is never repaired. `quake freshness` compares the partition ledger
with what a daily schedule should have produced by today: the newest loaded day must be
within `--max-lag-days` of yesterday (UTC), and no day in the trailing `--window` may be
missing. The daily workflow runs it after the pipeline, with the window equal to the lookback.

## Code quality gates

CI runs ruff (lint and format) and mypy with `disallow_untyped_defs` over `src/` in one job.
It runs pytest, with branch coverage and a 90% floor (`fail_under` in `pyproject.toml`), on
Python 3.11–3.14 on Ubuntu and on 3.12 on Windows. Tests never touch
the network: the USGS client takes an injectable opener, and the pipeline takes an injectable
fetch function.

## Scheduling

`.github/workflows/daily-ingest.yml` runs `quake run` with state carried between runs in the
Actions cache. The cron trigger is commented out, so only manual runs are possible until the
owner turns it on. A cache miss is safe: the run starts from an empty warehouse and loads the
lookback window. For a long history, the cache is not durable storage (entries are evicted).
A real deployment would keep `data/` in object storage, for example S3, and back it up there.

## Known limitations

- This is the USGS ComCat view of the region. It is not the Japan Meteorological Agency
  catalog and should not be read as complete for small magnitudes.
- The bounding box is a rectangle, not Japan's territory.
- Staging rows are inserted with `executemany`, which is fine for hundreds of rows a day. A
  larger feed should load through DuckDB's JSON reader or Arrow instead.
- DuckDB allows one writer, so runs must not overlap. The workflow has a concurrency group for
  this.
