import json
from datetime import date

import duckdb
import pytest
from conftest import FakeSource, feature, payload

from quake_pipeline import cli
from quake_pipeline.extract import ExtractError
from quake_pipeline.pipeline import daily_window, date_range, reset_outputs, run_partitions
from quake_pipeline.warehouse import connect, file_fingerprints, table_fingerprints

D1, D2, D3 = date(2026, 10, 1), date(2026, 10, 2), date(2026, 10, 3)


def three_days() -> FakeSource:
    return FakeSource(
        {
            D1: payload(
                feature("us1", "2026-10-01T03:00:00", mag=4.1),
                feature("us2", "2026-10-01T16:00:00", mag=5.3, depth=420.0),  # JST 10-02
            ),
            D2: payload(feature("us3", "2026-10-02T10:00:00", mag=None)),
            # D3 has no events: an empty partition must still be recorded as loaded.
        }
    )


def query(settings, sql, params=None):
    con = connect(settings)
    try:
        return con.execute(sql, params or []).fetchall()
    finally:
        con.close()


def fingerprint(settings):
    con = connect(settings)
    try:
        return table_fingerprints(con), file_fingerprints(settings)
    finally:
        con.close()


def test_backfill_loads_partitions_models_and_metadata(settings):
    summary = run_partitions(settings, date_range(D1, D3), command="backfill", fetch=three_days())
    assert summary.status == "success"
    assert query(settings, "SELECT event_date, rows_loaded FROM partitions ORDER BY 1") == [
        (D1, 2),
        (D2, 1),
        (D3, 0),
    ]
    run = query(
        settings,
        "SELECT status, partitions_requested, partitions_succeeded, "
        "duration_ms >= 0, models_ms >= 0 FROM pipeline_runs",
    )
    assert run == [("success", 3, 3, True, True)]
    loads = query(
        settings,
        "SELECT event_date, source, rows_fetched, rows_loaded, status FROM partition_loads",
    )
    assert sorted(loads) == [
        (D1, "api", 2, 2, "success"),
        (D2, "api", 1, 1, "success"),
        (D3, "api", 0, 0, "success"),
    ]
    checks = json.loads(query(settings, "SELECT checks FROM partition_loads LIMIT 1")[0][0])
    assert {c["name"] for c in checks} >= {"schema", "not_null_keys", "unique_event_id"}
    assert (settings.marts_dir / "agg_daily_activity.parquet").exists()
    assert (settings.lake_dir / "event_date=2026-10-03" / "events.parquet").exists()


def test_daily_activity_uses_jst_dates_and_flags_partial_days(settings):
    run_partitions(settings, date_range(D1, D3), command="backfill", fetch=three_days())
    rows = query(
        settings,
        "SELECT event_date_jst, is_complete_day, n_events, n_m5_plus, max_magnitude, "
        "largest_event_id FROM agg_daily_activity ORDER BY 1",
    )
    assert rows == [
        (D1, False, 1, 0, 4.1, "us1"),  # UTC 09-30 not loaded
        (D2, True, 2, 1, 5.3, "us2"),  # us2 at 16:00 UTC on 10-01 is 01:00 JST on 10-02
        (D3, True, 0, 0, None, None),
        (date(2026, 10, 4), False, 0, 0, None, None),  # UTC 10-04 not loaded
    ]


def test_rerun_is_idempotent(settings):
    source = three_days()
    run_partitions(settings, date_range(D1, D3), command="backfill", fetch=source)
    first = fingerprint(settings)
    run_partitions(settings, date_range(D1, D3), command="backfill", fetch=source)
    second = fingerprint(settings)
    assert first == second
    assert first[0]["events"]["rows"] == 3
    assert query(settings, "SELECT count(*) FROM pipeline_runs") == [(2,)]


def test_rebuild_from_raw_reproduces_outputs_offline(settings):
    run_partitions(settings, date_range(D1, D3), command="backfill", fetch=three_days())
    before = fingerprint(settings)
    reset_outputs(settings)
    assert query(settings, "SELECT count(*) FROM events") == [(0,)]

    def no_network(day, settings):
        raise AssertionError("rebuild must not call the API")

    run_partitions(settings, date_range(D1, D3), command="rebuild", from_raw=True, fetch=no_network)
    assert fingerprint(settings) == before


def test_late_revision_replaces_the_event(settings):
    source = FakeSource({D1: payload(feature("us1", "2026-10-01T03:00:00", mag=4.0))})
    run_partitions(settings, [D1], command="run", fetch=source)
    source.days[D1] = payload(
        feature("us1", "2026-10-01T03:00:00", mag=4.6, updated="2026-10-08T00:00:00")
    )
    run_partitions(settings, [D1], command="run", fetch=source)
    assert query(settings, "SELECT event_id, magnitude FROM fct_events") == [("us1", 4.6)]


def test_event_deleted_upstream_disappears_on_reprocess(settings):
    source = FakeSource(
        {D1: payload(feature("us1", "2026-10-01T03:00:00"), feature("us2", "2026-10-01T04:00:00"))}
    )
    run_partitions(settings, [D1], command="run", fetch=source)
    source.days[D1] = payload(feature("us1", "2026-10-01T03:00:00"))
    run_partitions(settings, [D1], command="run", fetch=source)
    assert query(settings, "SELECT event_id FROM fct_events") == [("us1",)]


def test_origin_time_revised_across_midnight_keeps_one_row(settings):
    source = FakeSource({D1: payload(feature("us1", "2026-10-01T23:59:59", mag=4.0))})
    run_partitions(settings, [D1], command="run", fetch=source)
    # Revision moves the event into D2; only D2 is re-processed in this run.
    source.days[D2] = payload(
        feature("us1", "2026-10-02T00:00:01", mag=4.2, updated="2026-10-05T00:00:00")
    )
    run_partitions(settings, [D2], command="run", fetch=source)
    assert query(settings, "SELECT count(*) FROM events") == [(2,)]  # stale copy still in D1
    assert query(settings, "SELECT event_id, magnitude, event_date_jst FROM fct_events") == [
        ("us1", 4.2, D2)
    ]


def test_failed_partition_does_not_block_the_others(settings):
    source = three_days()
    source.days[D2] = ExtractError("2026-10-02: HTTP 500")
    summary = run_partitions(settings, date_range(D1, D3), command="backfill", fetch=source)
    assert summary.status == "partial"
    assert [p.event_date for p in summary.failed] == [D2]
    assert query(settings, "SELECT event_date FROM partitions ORDER BY 1") == [(D1,), (D3,)]
    assert query(settings, "SELECT status, partitions_failed FROM pipeline_runs") == [
        ("partial", 1)
    ]


def test_daily_window():
    assert daily_window(D3, 3) == [D1, D2, D3]
    assert daily_window(D3, 2, revisit_days=(100, 2)) == [date(2026, 6, 25), D1, D2, D3]
    with pytest.raises(ValueError):
        daily_window(D3, 0)
    with pytest.raises(ValueError):
        daily_window(D3, 1, revisit_days=(0,))
    with pytest.raises(ValueError):
        date_range(D3, D1)


def test_cli_run_processes_lookback_and_revisit_days(settings, monkeypatch):
    source = FakeSource()
    monkeypatch.setattr("quake_pipeline.pipeline.fetch_day", source)
    args = ["--data-dir", str(settings.data_dir), "run", "--date", "2026-10-03"]
    assert cli.main([*args, "--lookback", "2", "--revisit", "100"]) == 0
    assert sorted(source.calls) == [date(2026, 6, 25), D2, D3]  # fetched concurrently
    source.calls.clear()
    assert cli.main([*args, "--lookback", "1", "--revisit", "none"]) == 0
    assert source.calls == [D3]


def test_named_event_place_maps_to_its_region(settings):
    named = feature("us9", "2026-10-01T05:00:00", place="2026 Example Prefecture, Japan Earthquake")
    run_partitions(settings, [D1], command="run", fetch=FakeSource({D1: payload(named)}))
    assert query(settings, "SELECT place_region FROM fct_events") == [("Japan",)]


def test_cli_backfill_rebuild_fingerprint(settings, monkeypatch, capsys):
    monkeypatch.setattr("quake_pipeline.pipeline.fetch_day", three_days())
    data_dir = str(settings.data_dir)
    assert (
        cli.main(
            ["--data-dir", data_dir, "backfill", "--start", "2026-10-01", "--end", "2026-10-03"]
        )
        == 0
    )
    assert cli.main(["--data-dir", data_dir, "fingerprint", "--files"]) == 0
    first = json.loads(capsys.readouterr().out.split("\n", 1)[1])
    assert cli.main(["--data-dir", data_dir, "rebuild"]) == 0
    assert cli.main(["--data-dir", data_dir, "fingerprint", "--files"]) == 0
    second = json.loads(capsys.readouterr().out.split("\n", 1)[1])
    assert first == second
    assert cli.main(["--data-dir", data_dir, "runs", "--markdown"]) == 0
    assert "| rebuild | success |" in capsys.readouterr().out


def test_cli_exit_code_is_nonzero_on_failure(settings, monkeypatch):
    monkeypatch.setattr("quake_pipeline.pipeline.fetch_day", FakeSource({D1: ExtractError("down")}))
    assert (
        cli.main(
            ["--data-dir", str(settings.data_dir), "run", "--date", "2026-10-01", "--lookback", "1"]
            + ["--revisit", "none"]
        )
        == 1
    )


def test_marts_export_matches_warehouse(settings):
    run_partitions(settings, date_range(D1, D3), command="backfill", fetch=three_days())
    path = (settings.marts_dir / "agg_monthly_region.parquet").as_posix()
    assert duckdb.sql(f"SELECT place_region, n_events FROM read_parquet('{path}')").fetchall() == [
        ("Japan", 3)
    ]
