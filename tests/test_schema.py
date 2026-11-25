import json

import pytest
from conftest import feature, payload

from quake_pipeline.schema import STAGING_COLUMNS, SchemaError, parse_features


def test_valid_payload_parses_into_staging_rows():
    batch = parse_features(payload(feature("us1", "2026-10-01T01:00:00", mag=4.5)))
    assert batch.rows_fetched == 1
    row = dict(zip([c for c, _ in STAGING_COLUMNS], batch.rows[0], strict=True))
    assert row["event_id"] == "us1"
    assert row["magnitude"] == 4.5
    assert (row["latitude"], row["longitude"], row["depth_km"]) == (36.0, 141.0, 30.0)
    assert isinstance(row["azimuthal_gap"], float)  # integer gap is normalised to float


def test_empty_collection_is_valid():
    batch = parse_features(payload())
    assert batch.rows == [] and batch.rows_fetched == 0


def test_missing_property_fails_the_batch():
    bad = feature("us1", "2026-10-01T01:00:00")
    del bad["properties"]["updated"]
    with pytest.raises(SchemaError, match="missing property 'updated'"):
        parse_features(payload(bad))


@pytest.mark.parametrize(
    ("field", "value"),
    [("mag", "4.2"), ("updated", 1.5), ("tsunami", True), ("nst", "40"), ("place", 12)],
)
def test_wrong_type_fails_the_batch(field, value):
    bad = feature("us1", "2026-10-01T01:00:00")
    bad["properties"][field] = value
    with pytest.raises(SchemaError, match=field):
        parse_features(payload(bad))


def test_nulls_pass_schema_and_are_left_to_row_checks():
    batch = parse_features(payload(feature("us1", "2026-10-01T01:00:00", mag=None, depth=None)))
    assert len(batch.rows) == 1


def test_bad_geometry_fails_the_batch():
    bad = feature("us1", "2026-10-01T01:00:00")
    bad["geometry"]["coordinates"] = [141.0, 36.0]
    with pytest.raises(SchemaError, match="coordinates"):
        parse_features(payload(bad))


def test_not_a_feature_collection():
    with pytest.raises(SchemaError):
        parse_features(json.dumps({"type": "Feature"}).encode())
