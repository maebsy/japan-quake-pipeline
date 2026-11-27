from datetime import date

import duckdb
import pytest
from conftest import feature, payload

from quake_pipeline.quality import QualityError
from quake_pipeline.warehouse import connect, load_partition, quarantine_path

DAY = date(2026, 10, 1)


@pytest.fixture
def con(settings):
    con = connect(settings)
    yield con
    con.close()


def checks_by_name(checks):
    return {c.name: c for c in checks}


def good(n: int, prefix: str = "us") -> list[dict]:
    return [feature(f"{prefix}{i}", f"2026-10-01T{i // 60:02d}:{i % 60:02d}:00") for i in range(n)]


def test_clean_partition_loads_all_rows(con, settings):
    counts, checks = load_partition(con, DAY, payload(*good(3)), settings)
    assert counts == {
        "rows_fetched": 3,
        "rows_in_window": 3,
        "rows_valid": 3,
        "rows_rejected": 0,
        "rows_out_of_window": 0,
        "rows_loaded": 3,
        "rows_new": 3,
        "rows_changed": 0,
        "rows_deleted": 0,
    }
    assert all(c.status == "pass" for c in checks)


def test_null_key_and_out_of_range_rows_are_quarantined(con, settings):
    rows = [
        *good(40),
        feature("bad_depth", "2026-10-01T05:30:00", depth=None),
        feature("bad_lat", "2026-10-01T06:30:00", lat=60.0),
    ]
    counts, checks = load_partition(con, DAY, payload(*rows), settings)
    assert counts["rows_loaded"] == 40 and counts["rows_rejected"] == 2
    by_name = checks_by_name(checks)
    assert by_name["not_null_keys"].status == "warn" and by_name["not_null_keys"].observed == 1
    assert by_name["value_ranges"].status == "warn" and by_name["value_ranges"].observed == 1

    rejected_file = quarantine_path(DAY, settings).as_posix()
    quarantined = duckdb.sql(
        f"SELECT event_id, reject_reason FROM read_parquet('{rejected_file}') ORDER BY event_id"
    ).fetchall()
    assert quarantined == [("bad_depth", "null_depth_km"), ("bad_lat", "latitude_out_of_range")]


def test_rows_outside_the_day_window_are_dropped_not_rejected(con, settings):
    boundary = feature("next_day", "2026-10-02T00:00:00")  # endtime is inclusive upstream
    counts, _ = load_partition(con, DAY, payload(*good(2), boundary), settings)
    assert counts["rows_out_of_window"] == 1
    assert counts["rows_rejected"] == 0
    assert counts["rows_loaded"] == 2


def test_duplicate_ids_fail_and_keep_previous_version(con, settings):
    load_partition(con, DAY, payload(*good(2)), settings)
    dupes = [feature("dup", "2026-10-01T01:00:00"), feature("dup", "2026-10-01T02:00:00")]
    with pytest.raises(QualityError) as excinfo:
        load_partition(con, DAY, payload(*dupes), settings)
    assert checks_by_name(excinfo.value.checks)["unique_event_id"].status == "fail"
    ids = con.execute("SELECT event_id FROM events ORDER BY event_id").fetchall()
    assert ids == [("us0",), ("us1",)]


def test_too_many_rejects_fail_the_partition(con, settings):
    rows = [*good(8), *(feature(f"neg{i}", "2026-10-01T09:00:00", mag=11.0) for i in range(2))]
    with pytest.raises(QualityError, match="reject_threshold"):
        load_partition(con, DAY, payload(*rows), settings)
    assert con.execute("SELECT count(*) FROM events").fetchone()[0] == 0


def test_single_reject_in_small_partition_is_tolerated(con, settings):
    rows = [*good(3), feature("deep", "2026-10-01T09:00:00", depth=900.0)]
    counts, _ = load_partition(con, DAY, payload(*rows), settings)
    assert counts["rows_loaded"] == 3 and counts["rows_rejected"] == 1


def test_null_magnitude_is_kept_with_a_warning(con, settings):
    counts, checks = load_partition(
        con, DAY, payload(feature("nomag", "2026-10-01T03:00:00", mag=None)), settings
    )
    assert counts["rows_loaded"] == 1
    assert checks_by_name(checks)["null_magnitude"].status == "warn"


def test_quarantine_file_is_removed_when_a_rerun_is_clean(con, settings):
    load_partition(
        con, DAY, payload(*good(3), feature("x", "2026-10-01T09:00:00", depth=None)), settings
    )
    assert quarantine_path(DAY, settings).exists()
    load_partition(con, DAY, payload(*good(3)), settings)
    assert not quarantine_path(DAY, settings).exists()
