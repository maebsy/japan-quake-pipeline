import io
import json
import urllib.error
import urllib.parse
from datetime import date

import pytest
from conftest import feature, payload

from quake_pipeline.extract import (
    ExtractError,
    build_query_url,
    fetch_day,
    land_raw,
    read_raw,
)

DAY = date(2026, 10, 1)


class FakeResponse(io.BytesIO):
    def __init__(self, body: bytes, status: int = 200):
        super().__init__(body)
        self.status = status


def http_error(code: int) -> urllib.error.HTTPError:
    return urllib.error.HTTPError("https://example.invalid", code, "err", {}, None)


def scripted_opener(*outcomes):
    """Return an opener that yields the given responses/exceptions in order."""
    calls = []

    def opener(request, timeout):
        calls.append(request)
        outcome = outcomes[len(calls) - 1]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    opener.calls = calls
    return opener


def test_query_url_covers_one_utc_day_in_the_bbox(settings):
    query = urllib.parse.parse_qs(urllib.parse.urlparse(build_query_url(DAY, settings)).query)
    assert query["starttime"] == ["2026-10-01T00:00:00"]
    assert query["endtime"] == ["2026-10-02T00:00:00"]
    assert query["minlatitude"] == ["24.0"] and query["maxlongitude"] == ["150.0"]
    assert query["format"] == ["geojson"]


def test_sends_user_agent(settings):
    opener = scripted_opener(FakeResponse(payload()))
    fetch_day(DAY, settings, opener=opener, sleep=lambda s: None)
    assert opener.calls[0].get_header("User-agent") == settings.user_agent


def test_retries_transient_errors_then_succeeds(settings):
    body = payload(feature("us1", "2026-10-01T01:00:00"))
    sleeps = []
    opener = scripted_opener(http_error(503), urllib.error.URLError("reset"), FakeResponse(body))
    assert fetch_day(DAY, settings, opener=opener, sleep=sleeps.append) == body
    assert sleeps == [1, 2]


def test_gives_up_after_configured_attempts(settings):
    opener = scripted_opener(*(http_error(503) for _ in range(settings.http_retries)))
    with pytest.raises(ExtractError, match="giving up"):
        fetch_day(DAY, settings, opener=opener, sleep=lambda s: None)


def test_client_errors_are_not_retried(settings):
    opener = scripted_opener(http_error(400))
    with pytest.raises(ExtractError, match="HTTP 400"):
        fetch_day(DAY, settings, opener=opener, sleep=lambda s: None)
    assert len(opener.calls) == 1


def test_no_data_response_becomes_an_empty_collection(settings):
    opener = scripted_opener(FakeResponse(b"", status=204))
    doc = json.loads(fetch_day(DAY, settings, opener=opener, sleep=lambda s: None))
    assert doc["features"] == []


def test_non_json_body_is_an_extract_error(settings):
    opener = scripted_opener(FakeResponse(b"<html>maintenance</html>"))
    with pytest.raises(ExtractError, match="not JSON"):
        fetch_day(DAY, settings, opener=opener, sleep=lambda s: None)


def test_land_raw_overwrites_the_same_day(settings):
    land_raw(DAY, b"first", settings)
    path = land_raw(DAY, b"second", settings)
    assert read_raw(DAY, settings) == b"second"
    assert path.name == "events.geojson" and path.parent.name == "event_date=2026-10-01"
    assert not list(path.parent.glob("*.tmp"))


def http_error_with(code: int, headers: dict) -> urllib.error.HTTPError:
    return urllib.error.HTTPError("https://example.invalid", code, "err", headers, None)  # type: ignore[arg-type]


def test_rate_limited_response_honours_retry_after(settings):
    body = payload()
    sleeps = []
    opener = scripted_opener(http_error_with(429, {"Retry-After": "7"}), FakeResponse(body))
    assert fetch_day(DAY, settings, opener=opener, sleep=sleeps.append) == body
    assert sleeps == [7.0]


def test_rate_limited_without_retry_after_backs_off_long_and_caps(settings):
    sleeps = []
    opener = scripted_opener(*(http_error(429) for _ in range(settings.http_retries)))
    with pytest.raises(ExtractError, match="429"):
        fetch_day(DAY, settings, opener=opener, sleep=sleeps.append)
    # 10, 20, 40, then capped at max_backoff_s (60); no sleep after the last attempt.
    assert sleeps == [10.0, 20.0, 40.0, 60.0]


def test_retry_after_http_date_is_parsed():
    from datetime import UTC, datetime

    from quake_pipeline.extract import parse_retry_after

    now = datetime(2026, 11, 27, 12, 0, 0, tzinfo=UTC)
    assert parse_retry_after("Fri, 27 Nov 2026 12:00:30 GMT", now=now) == 30.0
    assert parse_retry_after("Fri, 27 Nov 2026 11:59:00 GMT", now=now) == 0.0
    assert parse_retry_after("soon", now=now) is None
    assert parse_retry_after(None) is None


def test_rate_limiter_spaces_request_starts():
    from quake_pipeline.extract import RateLimiter

    clock = {"t": 100.0}
    sleeps = []

    def sleep(seconds):
        sleeps.append(seconds)
        clock["t"] += seconds

    limiter = RateLimiter(2.0, clock=lambda: clock["t"], sleep=sleep)
    for _ in range(4):
        limiter.wait()
    assert sleeps == [0.5, 0.5, 0.5]  # first request immediate, then 2 per second
    clock["t"] += 10  # idle time is not banked into a burst beyond one request
    limiter.wait()
    limiter.wait()
    assert sleeps[-1] == 0.5 and len(sleeps) == 4


def test_rate_limiter_is_shared_across_threads():
    import threading
    import time as real_time

    from quake_pipeline.extract import RateLimiter

    limiter = RateLimiter(50.0)  # 20 ms between request starts
    started = []
    lock = threading.Lock()

    def worker():
        for _ in range(5):
            limiter.wait()
            with lock:
                started.append(real_time.perf_counter())

    t0 = real_time.perf_counter()
    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = max(started) - t0
    assert len(started) == 20
    # 20 starts from 4 threads need at least 19 intervals of 20 ms if the limit is shared.
    assert elapsed >= 19 * 0.02 * 0.95
