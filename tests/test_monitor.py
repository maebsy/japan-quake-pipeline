from datetime import date

from conftest import FakeSource

from quake_pipeline import cli
from quake_pipeline.extract import ExtractError
from quake_pipeline.monitor import check_freshness
from quake_pipeline.pipeline import date_range, run_partitions

TODAY = date(2026, 10, 10)  # a daily run on this date should have loaded up to 10-09


def test_up_to_date_warehouse_is_fresh(settings):
    run_partitions(
        settings,
        date_range(date(2026, 10, 3), date(2026, 10, 9)),
        command="run",
        fetch=FakeSource(),
    )
    result = check_freshness(settings, TODAY)
    assert result.ok
    assert (result.latest_loaded, result.lag_days, result.missing_in_window) == (
        date(2026, 10, 9),
        0,
        [],
    )
    assert result.last_success_at is not None


def test_lagging_warehouse_is_stale(settings):
    run_partitions(
        settings,
        date_range(date(2026, 10, 1), date(2026, 10, 7)),
        command="run",
        fetch=FakeSource(),
    )
    result = check_freshness(settings, TODAY, max_lag_days=1)
    assert not result.ok
    assert result.lag_days == 2
    assert result.missing_in_window == [date(2026, 10, 8), date(2026, 10, 9)]


def test_unrepaired_failed_day_is_a_hole(settings):
    source = FakeSource({date(2026, 10, 5): ExtractError("HTTP 503")})
    run_partitions(
        settings, date_range(date(2026, 10, 3), date(2026, 10, 9)), command="run", fetch=source
    )
    result = check_freshness(settings, TODAY)
    assert result.lag_days == 0
    assert result.missing_in_window == [date(2026, 10, 5)]
    assert not result.ok


def test_empty_warehouse_is_stale(settings):
    result = check_freshness(settings, TODAY)
    assert (result.latest_loaded, result.lag_days, result.ok) == (None, None, False)


def test_cli_freshness_exit_codes(settings, capsys):
    run_partitions(
        settings,
        date_range(date(2026, 10, 3), date(2026, 10, 9)),
        command="run",
        fetch=FakeSource(),
    )
    base = ["--data-dir", str(settings.data_dir), "freshness"]
    assert cli.main([*base, "--today", "2026-10-10"]) == 0
    assert "freshness: ok" in capsys.readouterr().out
    assert cli.main([*base, "--today", "2026-10-13", "--max-lag-days", "2"]) == 1
    out = capsys.readouterr().out
    assert "STALE" in out and "lag 3 d" in out and "2026-10-12" in out
