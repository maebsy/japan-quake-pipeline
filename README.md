# japan-quake-pipeline

English | [日本語](README.ja.md)

An incremental daily batch pipeline for USGS earthquake data around Japan, built on Python,
DuckDB and Parquet. It covers incremental loading, data-quality checks at load time, a SQL
analytics layer, idempotent re-runs and backfills, and run metadata, at a size that runs on a
laptop.

Design notes: [docs/design.md](docs/design.md). Table and column reference:
[docs/data-dictionary.md](docs/data-dictionary.md). SQL analysis of the 2025 data, generated
from the warehouse: [docs/analysis-2025.md](docs/analysis-2025.md).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/daily-activity-dark.png">
  <img alt="Bar chart of earthquakes per JST day around Japan in 2025. Most days have 0 to 10 events; the busiest day, Nov 9, had 53 events (max M6.8); the largest earthquake, M7.6, was on Dec 8." src="docs/img/daily-activity-light.png">
</picture>

## What it does

```
USGS FDSN API ─▶ raw/ (JSON per UTC day) ─▶ checks ─▶ lake/ (Parquet per day) ─▶ DuckDB
                                              └──▶ quarantine/ (rejected rows)      │
                                                                       sql/*.sql models
                                                                                    ▼
                                                        fct_events, agg_* ─▶ marts/*.parquet
```

- **Incremental daily loads.** The unit of work is one UTC day. `quake run` re-processes the
  trailing 7 days plus the days that are 100 and 180 days old, which is where USGS's late
  reviews land (measured below).
- **Idempotent.** Each day is replaced with a delete-insert inside one transaction, and every
  write is ordered. Re-running a day or a range gives the same output, which is checked with
  content and file hashes (`quake fingerprint`).
- **Concurrent extract, sequential load, polite client.** API calls run on a small thread
  pool (`--workers`, default 2) under one shared rate limit (2 requests/s). 429s honour
  `Retry-After` or back off up to 60 s. Results are consumed in date order and loaded by a
  single DuckDB writer, so the output does not depend on the worker count. The rate limit was
  added after an unthrottled 4-worker run got HTTP 429 from USGS; see
  [design notes](docs/design.md#politeness-and-rate-limits).
- **Backfill and replay.** `quake backfill --start --end` uses the same code path.
  `quake rebuild` rebuilds every derived table offline from the landed raw files.
- **Data-quality checks at load time.** Schema contract, null keys, value ranges, duplicate ids
  and a reject threshold. Bad rows go to `quarantine/` with a reason. A failing day keeps its
  last good version, and the run exits non-zero.
- **Model tests before publishing.** After the SQL models are built, six SQL assertions check
  uniqueness, nulls, accepted values and reconciliation between layers (for example, the daily
  aggregate must add up to the fact table). If any fails, the marts are not exported, the
  previous export stays, and the run is marked failed.
- **Change tracking.** Before a day is replaced, the stored version is compared with the new
  one: events that are new, changed (USGS `updated` time moved) or deleted upstream are
  counted per day and per run.
- **Run metadata.** `pipeline_runs`, `partition_loads` and `model_test_results` record row
  counts, durations, check results and test results per run and per day. `quake runs` prints
  them.
- **SQL analytics layer.** A deduplicating staging view, an event fact table with JST dates
  and magnitude/depth bands, and daily and monthly aggregates. Days with no events are kept,
  and partial days are flagged.
- **Freshness check.** `quake freshness` exits non-zero when the newest loaded day lags behind
  yesterday (UTC) or a recent day never loaded, so a stalled schedule fails visibly.
- **Automation.** CI runs ruff and mypy (`disallow_untyped_defs`), plus pytest with a 90% branch
  coverage floor on Python 3.11–3.14 (Ubuntu) and 3.12 (Windows), on every push and pull
  request. A daily ingest workflow (run, then freshness check) is written, but its schedule is
  commented out (not enabled).

## Data source and license

- [USGS Earthquake Catalog (ComCat)](https://earthquake.usgs.gov/fdsnws/event/1/), queried for
  the box lat 24–46, lon 122–150.
- USGS-authored data is in the U.S. public domain; USGS asks for credit
  ([USGS copyrights and credits](https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits)).
  Events in the catalog come from USGS and contributing seismic networks; the source network
  of each event is kept in the `network` column.
- This is the USGS view of the region, not the Japan Meteorological Agency catalog, and should
  not be read as complete for small magnitudes. No data files are committed; everything is
  re-created from the API.
- Code: MIT, see [LICENSE](LICENSE).

## Quick start

Requires [uv](https://docs.astral.sh/uv/) and Python 3.11+.

```bash
uv sync
uv run pytest                                              # offline, synthetic fixtures
uv run quake backfill --start 2025-01-01 --end 2025-01-31  # calls the USGS API
uv run quake runs
uv run quake fingerprint --files
```

Commands (all accept `--data-dir`, default `./data` or `$QUAKE_DATA_DIR`):

| Command | What it does |
|---|---|
| `quake run [--date D] [--lookback N] [--revisit A,B] [--workers W]` | scheduled run: re-process UTC days D−N+1..D plus the days A and B days before D (defaults: yesterday, 7, `100,180`) |
| `quake backfill --start S --end E [--from-raw] [--workers W]` | process an explicit range, from the API or from landed raw files |
| `quake rebuild` | drop derived data and rebuild everything from landed raw files, offline |
| `quake fingerprint [--files]` | row counts and content hashes of all output tables (and Parquet files) |
| `quake freshness [--max-lag-days N] [--window N]` | exit 1 if the newest day lags behind yesterday or recent days are missing |
| `quake runs [--limit N] [--markdown]` | recent run metadata |

Set `QUAKE_USER_AGENT` to identify your client to USGS.

## Outputs

| Table / file | Grain |
|---|---|
| `events` (DuckDB), `lake/events/event_date=*/events.parquet` | one validated event per UTC partition |
| `partitions` | one row per loaded UTC day (rows loaded, rows rejected, latest source update) |
| `fct_events` → `marts/fct_events.parquet` | one row per event (latest version), UTC and JST times, bands |
| `agg_daily_activity` | one row per JST day: counts, M4+/M5+, max magnitude, largest event, `is_complete_day` |
| `agg_monthly_magnitude_depth` | JST month × magnitude band × depth class |
| `agg_monthly_region` | JST month × USGS place region |
| `pipeline_runs`, `partition_loads`, `model_test_results` | run metadata (not part of the fingerprinted outputs) |

## Measured results

Every number below comes from one run of [`scripts/measure.sh`](scripts/measure.sh). The full
log and the fingerprint files are in [`docs/measurements/2026-11-27/`](docs/measurements/2026-11-27/).

- **Date:** 2026-11-27 (UTC)
- **Code:** commit `390a6fe`
- **Environment:** Windows 10 (Git Bash), Python 3.12.10, uv 0.13.9, DuckDB 2.0.1, home
  internet connection.

An earlier run on 2026-11-25 at commit `439baaa` is kept in
[`docs/measurements/2026-11-25/`](docs/measurements/2026-11-25/). Its fingerprints are
identical to this run's: same table hashes and same Parquet SHA-256, two days and ten commits
apart. A failed run from earlier on 2026-11-27, which led to the rate limit, is kept in
[`docs/measurements/2026-11-27-rate-limited/`](docs/measurements/2026-11-27-rate-limited/).

### Build, tests and idempotency

| Step | Command | Result | Wall time |
|---|---|---|---|
| Lint | `uv run ruff check .` and `uv run ruff format --check .` | pass | 0.2 s |
| Types | `uv run mypy` | no issues in 10 source files | 0.5 s |
| Tests | `uv run pytest --cov` | 62 passed (offline), 93.65% branch coverage (floor 90%) | 14.8 s |
| Full run, sequential fetch | `uv run quake backfill --start 2025-01-01 --end 2025-12-31 --workers 1` | 365/365 partitions, 1,345 events loaded (all new), 0 rejected, model tests 6/6 | 238.4 s |
| Re-run, 2 workers, 2 req/s | the same range with the default `--workers 2` | identical to the full run; 0 new, 0 changed, 0 deleted | 183.4 s |
| Offline rebuild | `uv run quake rebuild` | identical to the full run | 17.1 s |
| Scheduled run | `uv run quake run --date 2025-12-31` (7-day lookback plus 100- and 180-day revisits = 9 partitions) | identical to the full run | 5.1 s |
| Freshness | `uv run quake freshness --today 2026-01-01` | ok: latest loaded 2025-12-31, lag 0 d, no missing days | 0.5 s |

"Identical" means that after each step, `uv run quake fingerprint --files` reported the same
row count and content hash for all 6 output tables, and the same SHA-256 for all 369 Parquet
files (365 lake partitions and 4 marts). The second row also shows that concurrent fetching
does not change the output.

The API re-run matches only because USGS did not revise any 2025 event between the two runs,
and the change counts confirm it: 0 new, 0 changed, 0 deleted. The offline rebuild is the
comparison that does not depend on the source.

Where the time goes: in the sequential full run, 221 s of the 238 s are API calls (365
requests, about 0.6 s each), 15 s are partition loads, and building and testing the models
takes 0.1 s. The 2-worker re-run is bounded by the rate limit: 365 requests at 2 per second
take at least 182.5 s. An earlier unthrottled 4-worker run finished in 54.6 s, but USGS
answered the next run with HTTP 429. The limit trades that speed for being a polite client
(see the [design notes](docs/design.md#politeness-and-rate-limits)).

### What the 2025 data looks like (fetched 2026-11-27)

- **Events:** 1,345 events, all with `type = earthquake`. By magnitude: M3: 3, M4: 1,193,
  M5: 136, M6+: 13, none below M3. In this region the USGS catalog is essentially an M4+
  catalog.
- **Depth:** shallow (<70 km) 1,067, intermediate (70–300 km) 200, deep (≥300 km) 78.
- **Daily activity:** 364 complete JST days, with a mean of 3.68 events per day. The busiest
  was 2025-11-09 (JST), with 53 events and a maximum of M6.8.
- **Largest event:** M7.6 at 2025-12-08 23:15 JST, labelled
  "2025 Aomori Prefecture, Japan Earthquake" by USGS.
- **Data quality:** no row was rejected and no check raised a warning in any 2025 partition.
  The reject, quarantine and fail paths are exercised by the tests with synthetic bad rows,
  not by real data.
- **Storage:** 1.10 MB of raw JSON, 1.04 MB of Parquet across 365 daily files, 70 KB of mart
  Parquet, and a 5.5 MB DuckDB file (including run metadata). With about 4 events per day, each
  Parquet file is mostly fixed overhead, so the lake is not smaller than the raw JSON. Daily files were chosen for
  idempotent replacement, not for compression.

### Revision lag: why the scheduled run revisits old days

Revision lag here is the time from an event's origin to its last USGS update, as of the fetch
date:

| Last update within | 7 d | 30 d | 60 d | 90 d | 100 d | 180 d | 365 d |
|---|---|---|---|---|---|---|---|
| Share of 2025 events | 0.0% | 0.0% | 0.0% | 89.4% | 96.3% | 99.2% | 99.9% |

The median lag was 77.7 days (p10 67.4, p90 90.3). A 7-day lookback alone would therefore
only ever store preliminary versions. `quake run` also re-processes the days that are 100 and
180 days old. Re-reading a day at 100 days would have caught the final version of 96.3% of
2025 events, and at 180 days 99.2%. This is one year of data seen from one date, not a
guarantee for future revisions.

### Reproduce

```bash
bash scripts/measure.sh            # about 10 minutes, about 740 USGS API requests
uv run python scripts/stats.py     # the summary numbers above, from ./data
```

Durations depend on the network. Row counts and hashes change only if USGS revises 2025
events.

## Scheduling

[`daily-ingest.yml`](.github/workflows/daily-ingest.yml) runs `quake run` and keeps `data/`
between runs in the GitHub Actions cache. It can only be started manually, because the cron
trigger is commented out. It has not been run on GitHub yet. Before enabling it, note that the
Actions cache is evicted after 7 days without use, so a long-lived deployment should keep
`data/` in object storage instead.

## Project layout

```
src/quake_pipeline/
  extract.py     USGS client (retries, 204 handling, limit guard) and raw landing
  schema.py      source contract and parsing
  quality.py     row and batch checks
  warehouse.py   DDL, partition load (Parquet + delete-insert), models, exports, fingerprints
  pipeline.py    orchestration (concurrent extract, sequential load) and run metadata
  monitor.py     freshness check
  cli.py         `quake` command
  sql/           analytics models, run in file order
  sql_tests/     model tests: each SELECT returns offending rows, zero rows = pass
tests/           pytest, synthetic USGS-shaped fixtures, no network
scripts/         measure.sh (reproduces "Measured results"), stats.py, report.py (analysis),
                 plot_daily.py (chart)
docs/            design notes, data dictionary, measurement logs, chart images
```
