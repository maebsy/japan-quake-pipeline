from datetime import date

import duckdb
from conftest import FakeSource, feature, payload

from quake_pipeline.pipeline import run_partitions
from quake_pipeline.warehouse import connect

D1 = date(2026, 10, 1)


def last_load(settings):
    con = connect(settings)
    try:
        return con.execute(
            "SELECT rows_new, rows_changed, rows_deleted FROM partition_loads "
            "ORDER BY started_at DESC LIMIT 1"
        ).fetchone()
    finally:
        con.close()


def test_first_load_counts_every_row_as_new(settings):
    source = FakeSource(
        {D1: payload(feature("us1", "2026-10-01T01:00:00"), feature("us2", "2026-10-01T02:00:00"))}
    )
    summary = run_partitions(settings, [D1], command="run", fetch=source)
    assert last_load(settings) == (2, 0, 0)
    assert summary.partitions[0].rows_new == 2


def test_identical_reload_reports_no_changes(settings):
    source = FakeSource({D1: payload(feature("us1", "2026-10-01T01:00:00"))})
    run_partitions(settings, [D1], command="run", fetch=source)
    run_partitions(settings, [D1], command="run", fetch=source)
    assert last_load(settings) == (0, 0, 0)


def test_revision_insert_and_deletion_are_counted_separately(settings):
    source = FakeSource(
        {D1: payload(feature("us1", "2026-10-01T01:00:00"), feature("us2", "2026-10-01T02:00:00"))}
    )
    run_partitions(settings, [D1], command="run", fetch=source)
    source.days[D1] = payload(
        feature("us1", "2026-10-01T01:00:00", mag=4.8, updated="2026-12-20T00:00:00"),  # revised
        feature("us3", "2026-10-01T03:00:00"),  # late arrival; us2 deleted upstream
    )
    run_partitions(settings, [D1], command="run", fetch=source)
    assert last_load(settings) == (1, 1, 1)


def test_failed_partition_records_no_change_counts(settings):
    dupes = payload(feature("dup", "2026-10-01T01:00:00"), feature("dup", "2026-10-01T02:00:00"))
    run_partitions(settings, [D1], command="run", fetch=FakeSource({D1: dupes}))
    assert last_load(settings) == (None, None, None)


def test_connect_migrates_an_older_warehouse(settings):
    settings.data_dir.mkdir(parents=True)
    old = duckdb.connect(str(settings.warehouse_path))
    old.execute(
        "CREATE TABLE partition_loads (run_id VARCHAR, event_date DATE, source VARCHAR, "
        "started_at TIMESTAMP, extract_ms BIGINT, load_ms BIGINT, rows_fetched INTEGER, "
        "rows_in_window INTEGER, rows_out_of_window INTEGER, rows_rejected INTEGER, "
        "rows_loaded INTEGER, status VARCHAR, checks JSON, error VARCHAR)"
    )
    old.close()
    con = connect(settings)
    try:
        columns = {row[0] for row in con.execute("DESCRIBE partition_loads").fetchall()}
    finally:
        con.close()
    assert {"rows_new", "rows_changed", "rows_deleted"} <= columns
    run_partitions(
        settings,
        [D1],
        command="run",
        fetch=FakeSource({D1: payload(feature("us1", "2026-10-01T01:00:00"))}),
    )
    assert last_load(settings) == (1, 0, 0)
