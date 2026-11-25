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
