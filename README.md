# japan-quake-pipeline

An incremental daily batch pipeline for USGS earthquake data around Japan, built on Python,
DuckDB and Parquet. It covers incremental loading, data-quality checks at load time, a SQL
analytics layer, idempotent re-runs and backfills, and run metadata, at a size that runs on a
laptop.

Design notes: [docs/design.md](docs/design.md).

## What it does

```
USGS FDSN API ─▶ raw/ (JSON per UTC day) ─▶ checks ─▶ lake/ (Parquet per day) ─▶ DuckDB
                                              └──▶ quarantine/ (rejected rows)      │
                                                                       sql/*.sql models
                                                                                    ▼
                                                        fct_events, agg_* ─▶ marts/*.parquet
```

- **Incremental daily loads.** The unit of work is one UTC day. `quake run` re-processes the
  trailing 7 days, so late USGS revisions and deletions are picked up.
- **Idempotent.** Each day is replaced with a delete-insert inside one transaction, and every
  write is ordered. Re-running a day or a range gives the same output, which is checked with
  content and file hashes (`quake fingerprint`).
- **Backfill and replay.** `quake backfill --start --end` uses the same code path.
  `quake rebuild` rebuilds every derived table offline from the landed raw files.
- **Data-quality checks at load time.** Schema contract, null keys, value ranges, duplicate ids
  and a reject threshold. Bad rows go to `quarantine/` with a reason. A failing day keeps its
  last good version, and the run exits non-zero.
- **Run metadata.** `pipeline_runs` and `partition_loads` record row counts, durations and
  check results per run and per day. `quake runs` prints them.
- **SQL analytics layer.** A deduplicating staging view, an event fact table with JST dates
  and magnitude/depth bands, and daily and monthly aggregates. Days with no events are kept,
  and partial days are flagged.
- **Automation.** CI (ruff + pytest) runs on push and pull request. A daily ingest workflow is
  written, but its schedule is commented out (not enabled).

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
| `quake run [--date D] [--lookback N]` | scheduled run: re-process UTC days D−N+1..D (default: yesterday, 7 days) |
| `quake backfill --start S --end E [--from-raw]` | process an explicit range, from the API or from landed raw files |
| `quake rebuild` | drop derived data and rebuild everything from landed raw files, offline |
| `quake fingerprint [--files]` | row counts and content hashes of all output tables (and Parquet files) |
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
| `pipeline_runs`, `partition_loads` | run metadata (not part of the fingerprinted outputs) |

## Measured results

RESULTS_PLACEHOLDER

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
  pipeline.py    orchestration and run metadata
  cli.py         `quake` command
  sql/           analytics models, run in file order
tests/           pytest, synthetic USGS-shaped fixtures, no network
docs/design.md   design notes
```
