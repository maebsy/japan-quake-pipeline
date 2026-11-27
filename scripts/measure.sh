#!/usr/bin/env bash
# Reproduces the "Measured results" in the README:
# lint + tests, then on a clean data dir a full-year backfill, an API re-run, an offline
# rebuild and a scheduled run, comparing output fingerprints after each step.
# Calls the USGS API about 740 times (two backfills of 365 days, one scheduled run).
#
# usage: scripts/measure.sh [OUT_DIR]   (default: measurements/latest, git-ignored)
set -u
cd "$(dirname "$0")/.."
OUT="${1:-measurements/latest}"
START="${MEASURE_START:-2025-01-01}"
END="${MEASURE_END:-2025-12-31}"
export QUAKE_DATA_DIR="${QUAKE_DATA_DIR:-data}"

rm -rf "$OUT" "$QUAKE_DATA_DIR"
mkdir -p "$OUT"

step() {
  echo "\$ $*"
  local t0 t1 rc
  t0=$(date +%s.%N)
  "$@"
  rc=$?
  t1=$(date +%s.%N)
  echo "exit=$rc wall_s=$(awk "BEGIN {printf \"%.1f\", $t1 - $t0}")"
}
fingerprint() {
  uv run quake fingerprint --files > "$OUT/$1.json"
  echo "\$ uv run quake fingerprint --files > $1.json  (exit=$?)"
}

{
  echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "env: $(uv --version) | $(uv run python --version) | duckdb $(uv run python -c 'import duckdb; print(duckdb.__version__)') | $(uname -s) | commit $(git rev-parse --short HEAD)"
  step uv sync --locked
  step uv run ruff check .
  step uv run ruff format --check .
  step uv run mypy
  step uv run pytest --cov --cov-report=term
  # Full run with sequential API calls, then the re-run with the default 2 concurrent
  # fetches (rate-limited to 2 requests/s): the comparison covers both idempotency and fetch concurrency.
  step uv run quake backfill --start "$START" --end "$END" --workers 1
  fingerprint fp1
  step uv run quake backfill --start "$START" --end "$END"
  fingerprint fp2
  step uv run quake rebuild
  fingerprint fp3
  step uv run quake run --date "$END"
  fingerprint fp4
  step uv run quake freshness --today "$(date -u -d "$END + 1 day" +%Y-%m-%d 2>/dev/null || echo 2026-01-01)"
  step uv run quake runs --limit 10
  uv run python - "$OUT" <<'PY'
import json, sys
out = sys.argv[1]
fps = [json.load(open(f"{out}/fp{i}.json")) for i in range(1, 5)]
labels = {2: "API re-run (2 workers)", 3: "offline rebuild", 4: "scheduled run"}
for i in (2, 3, 4):
    same_tables = fps[0]["tables"] == fps[i - 1]["tables"]
    same_files = fps[0]["files"] == fps[i - 1]["files"]
    print(f"full run vs {labels[i]}: tables identical={same_tables}, "
          f"parquet files identical={same_files} ({len(fps[i - 1]['files'])} files)")
print(json.dumps(fps[0]["tables"], sort_keys=True))
PY
  echo "--- stats"
  uv run python scripts/stats.py "$QUAKE_DATA_DIR"
  echo "--- report"
  uv run python scripts/report.py "$QUAKE_DATA_DIR" docs/analysis-2025.md
} 2>&1 | tee "$OUT/log.txt"
