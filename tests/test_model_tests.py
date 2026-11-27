from datetime import date

from conftest import FakeSource, feature, payload

from quake_pipeline import warehouse
from quake_pipeline.pipeline import date_range, run_partitions
from quake_pipeline.warehouse import connect, model_test_files, run_model_tests

D1, D2 = date(2026, 10, 1), date(2026, 10, 2)


def source() -> FakeSource:
    return FakeSource(
        {
            D1: payload(
                feature("us1", "2026-10-01T03:00:00"), feature("us2", "2026-10-01T20:00:00")
            ),
            D2: payload(feature("us3", "2026-10-02T05:00:00", mag=None)),
        }
    )


def test_all_model_tests_pass_on_a_normal_run(settings):
    summary = run_partitions(settings, date_range(D1, D2), command="backfill", fetch=source())
    assert summary.status == "success"
    assert {t["test"] for t in summary.model_tests} == {
        name.removesuffix(".sql") for name, _ in model_test_files()
    }
    assert all(t["status"] == "pass" for t in summary.model_tests)
    con = connect(settings)
    try:
        stored = con.execute(
            "SELECT count(*), count(*) FILTER (WHERE status = 'pass') FROM model_test_results"
        ).fetchone()
    finally:
        con.close()
    assert stored == (len(model_test_files()), len(model_test_files()))


def test_each_model_test_detects_its_defect(settings):
    run_partitions(settings, date_range(D1, D2), command="backfill", fetch=source())
    con = connect(settings)
    try:
        # Break the built tables in ways the loader can never produce, one per test.
        con.execute("INSERT INTO fct_events SELECT * FROM fct_events WHERE event_id = 'us1'")
        con.execute("UPDATE fct_events SET magnitude_band = 'M9000' WHERE event_id = 'us3'")
        con.execute("UPDATE partitions SET rows_loaded = 99 WHERE event_date = DATE '2026-10-02'")
        con.execute("UPDATE agg_monthly_region SET n_events = n_events + 1")
        results = {t["test"]: t for t in run_model_tests(con)}
    finally:
        con.close()
    assert results["fct_events_unique_event_id"]["status"] == "fail"
    assert results["fct_events_accepted_values"]["status"] == "fail"
    assert results["fct_events_reconciles_with_events"]["status"] == "fail"
    assert results["partitions_reconcile_with_events"]["status"] == "fail"
    assert results["aggregates_reconcile_with_fct"]["status"] == "fail"
    assert results["fct_events_not_null"]["status"] == "pass"


def test_failing_model_test_blocks_mart_export(settings, monkeypatch):
    run_partitions(settings, [D1], command="run", fetch=source())
    mart = settings.marts_dir / "fct_events.parquet"
    before = mart.read_bytes()

    real = warehouse.model_test_files
    monkeypatch.setattr(
        "quake_pipeline.warehouse.model_test_files",
        lambda: [*real(), ("always_fails.sql", "SELECT 1 AS broken")],
    )
    summary = run_partitions(settings, date_range(D1, D2), command="backfill", fetch=source())
    assert summary.status == "failed"
    assert [t["test"] for t in summary.model_tests if t["status"] == "fail"] == ["always_fails"]
    assert mart.read_bytes() == before  # previous export kept, D2 not published
    con = connect(settings)
    try:
        error = con.execute(
            "SELECT error FROM pipeline_runs ORDER BY started_at DESC LIMIT 1"
        ).fetchone()[0]
    finally:
        con.close()
    assert "model tests failed: always_fails" in error
