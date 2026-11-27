"""Command-line entry point: `quake <command>`."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date

from .config import Settings, load_settings
from .monitor import check_freshness
from .pipeline import (
    RunSummary,
    daily_window,
    date_range,
    landed_raw_days,
    reset_outputs,
    run_partitions,
    utcnow,
)
from .warehouse import connect, file_fingerprints, table_fingerprints


def _date(value: str) -> date:
    return date.fromisoformat(value)


def _ages(value: str) -> tuple[int, ...]:
    if value.strip().lower() == "none":
        return ()
    return tuple(int(part) for part in value.split(",") if part.strip())


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="quake", description=__doc__)
    parser.add_argument("--data-dir", help="data directory (default: $QUAKE_DATA_DIR or ./data)")
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="scheduled run: re-process the trailing lookback window")
    run.add_argument("--date", type=_date, help="last UTC day to process (default: yesterday)")
    run.add_argument("--lookback", type=int, help="days to re-process (default: 7)")
    run.add_argument(
        "--revisit",
        type=_ages,
        help="comma-separated ages in days to re-process as well, or 'none' (default: 100,180)",
    )

    workers_help = "concurrent API requests (default: 2, max 2 req/s); loading stays sequential"
    run.add_argument("--workers", type=int, help=workers_help)

    backfill = sub.add_parser("backfill", help="process an explicit UTC date range")
    backfill.add_argument("--start", type=_date, required=True)
    backfill.add_argument("--end", type=_date, required=True)
    backfill.add_argument("--workers", type=int, help=workers_help)
    backfill.add_argument(
        "--from-raw",
        action="store_true",
        help="re-load landed raw files instead of calling the API",
    )

    sub.add_parser("rebuild", help="drop derived data and rebuild everything from landed raw files")

    fp = sub.add_parser("fingerprint", help="row counts and content hashes of all outputs")
    fp.add_argument("--files", action="store_true", help="also hash every Parquet file")

    fresh = sub.add_parser(
        "freshness", help="exit non-zero if loads lag behind yesterday or have recent holes"
    )
    fresh.add_argument("--max-lag-days", type=int, default=1)
    fresh.add_argument("--window", type=int, default=7, help="days checked for holes")
    fresh.add_argument("--today", type=_date, help="reference UTC date (default: today)")

    runs = sub.add_parser("runs", help="show recent run metadata")
    runs.add_argument("--limit", type=int, default=5)
    runs.add_argument("--markdown", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = load_settings(args.data_dir)

    if args.command == "run":
        lookback = args.lookback or settings.lookback_days
        revisit = settings.revisit_days if args.revisit is None else args.revisit
        days = daily_window(args.date, lookback, revisit)
        workers = args.workers or settings.fetch_workers
        summary = run_partitions(settings, days, command="run", workers=workers)
        return _report(summary)
    if args.command == "backfill":
        days = date_range(args.start, args.end)
        workers = args.workers or settings.fetch_workers
        summary = run_partitions(
            settings, days, command="backfill", from_raw=args.from_raw, workers=workers
        )
        return _report(summary)
    if args.command == "rebuild":
        days = landed_raw_days(settings)
        if not days:
            print("no landed raw files to rebuild from", file=sys.stderr)
            return 1
        reset_outputs(settings)
        return _report(run_partitions(settings, days, command="rebuild", from_raw=True))
    if args.command == "fingerprint":
        con = connect(settings)
        try:
            out: dict[str, object] = {"tables": table_fingerprints(con)}
        finally:
            con.close()
        if args.files:
            out["files"] = file_fingerprints(settings)
        print(json.dumps(out, indent=2, sort_keys=True))
        return 0
    if args.command == "freshness":
        today = args.today or utcnow().date()
        result = check_freshness(
            settings, today, max_lag_days=args.max_lag_days, window_days=args.window
        )
        missing = ", ".join(d.isoformat() for d in result.missing_in_window) or "none"
        print(
            f"freshness: {'ok' if result.ok else 'STALE'} | expected latest "
            f"{result.expected_latest} | latest loaded {result.latest_loaded} | "
            f"lag {result.lag_days} d (max {result.max_lag_days}) | "
            f"missing in last {args.window} d: {missing} | last success {result.last_success_at}"
        )
        return 0 if result.ok else 1
    if args.command == "runs":
        print(_runs_table(settings, args.limit, args.markdown))
        return 0
    raise AssertionError(args.command)


def _report(summary: RunSummary) -> int:
    loaded = sum(p.rows_loaded or 0 for p in summary.partitions)
    rejected = sum(p.rows_rejected or 0 for p in summary.partitions)
    n_ok = len(summary.partitions) - len(summary.failed)
    tests_ok = sum(t["status"] == "pass" for t in summary.model_tests)
    new, changed, deleted = (
        sum(getattr(p, f) or 0 for p in summary.partitions)
        for f in ("rows_new", "rows_changed", "rows_deleted")
    )
    print(
        f"run {summary.run_id[:8]} {summary.command}: {summary.status} | "
        f"partitions {n_ok}/{len(summary.partitions)} ok | "
        f"rows loaded {loaded}, rejected {rejected} | "
        f"new {new}, changed {changed}, deleted {deleted} | "
        f"model tests {tests_ok}/{len(summary.model_tests)} passed | "
        f"{summary.duration_ms} ms total, {summary.models_ms} ms models"
    )
    for p in summary.failed:
        print(f"  FAILED {p.event_date}: {p.error}", file=sys.stderr)
    for t in summary.model_tests:
        if t["status"] == "fail":
            print(f"  MODEL TEST FAILED {t['test']}: {t['failing_rows']} rows", file=sys.stderr)
    return 0 if summary.status == "success" else 1


def _runs_table(settings: Settings, limit: int, markdown: bool) -> str:
    con = connect(settings)
    try:
        rows = con.execute(
            """
            SELECT r.run_id[:8], r.command, r.status, strftime(r.started_at, '%Y-%m-%d %H:%M:%S'),
                   r.duration_ms, r.partitions_requested, r.partitions_failed,
                   coalesce(sum(l.rows_fetched), 0), coalesce(sum(l.rows_loaded), 0),
                   coalesce(sum(l.rows_rejected), 0),
                   coalesce(sum(l.rows_new), 0) || '/' || coalesce(sum(l.rows_changed), 0)
                       || '/' || coalesce(sum(l.rows_deleted), 0),
                   (SELECT count(*) FILTER (WHERE t.status = 'pass') || '/' || count(*)
                    FROM model_test_results t WHERE t.run_id = r.run_id)
            FROM pipeline_runs r LEFT JOIN partition_loads l USING (run_id)
            GROUP BY r.run_id, r.command, r.status, r.started_at, r.duration_ms,
                     r.partitions_requested, r.partitions_failed
            ORDER BY r.started_at DESC LIMIT ?
            """,
            [limit],
        ).fetchall()
    finally:
        con.close()
    header = [
        "run",
        "command",
        "status",
        "started (UTC)",
        "ms",
        "partitions",
        "failed",
        "fetched",
        "loaded",
        "rejected",
        "new/changed/deleted",
        "model tests",
    ]
    if markdown:
        lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
        lines += ["| " + " | ".join(str(v) for v in row) + " |" for row in rows]
        return "\n".join(lines)
    widths = [max(len(str(x)) for x in [h, *(r[i] for r in rows)]) for i, h in enumerate(header)]
    fmt = "  ".join(f"{{:<{w}}}" for w in widths)
    return "\n".join([fmt.format(*header), *(fmt.format(*map(str, r)) for r in rows)])


if __name__ == "__main__":
    raise SystemExit(main())
