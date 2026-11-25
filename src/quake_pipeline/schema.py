"""Source contract for USGS GeoJSON features.

Schema problems (a missing field or a value of the wrong type) mean the source contract
changed, so they fail the whole partition. Null values are allowed here and are handled
row by row in `quality.py`.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

_NUMBER = (int, float)

# property name -> (allowed python types); None is always allowed.
PROPERTY_CONTRACT: dict[str, tuple[type, ...]] = {
    "time": (int,),
    "updated": (int,),
    "mag": _NUMBER,
    "magType": (str,),
    "place": (str,),
    "type": (str,),
    "status": (str,),
    "tsunami": (int,),
    "sig": (int,),
    "net": (str,),
    "nst": (int,),
    "gap": _NUMBER,
    "rms": _NUMBER,
}

# Staging columns, in order, with their DuckDB types.
STAGING_COLUMNS: list[tuple[str, str]] = [
    ("event_id", "VARCHAR"),
    ("event_time_ms", "BIGINT"),
    ("updated_ms", "BIGINT"),
    ("latitude", "DOUBLE"),
    ("longitude", "DOUBLE"),
    ("depth_km", "DOUBLE"),
    ("magnitude", "DOUBLE"),
    ("mag_type", "VARCHAR"),
    ("place", "VARCHAR"),
    ("event_type", "VARCHAR"),
    ("review_status", "VARCHAR"),
    ("tsunami_flag", "INTEGER"),
    ("significance", "INTEGER"),
    ("network", "VARCHAR"),
    ("n_stations", "INTEGER"),
    ("azimuthal_gap", "DOUBLE"),
    ("rms", "DOUBLE"),
]

MAX_REPORTED_ISSUES = 10


class SchemaError(ValueError):
    def __init__(self, issues: list[str]):
        self.issues = issues
        shown = "; ".join(issues[:MAX_REPORTED_ISSUES])
        more = (
            f" (+{len(issues) - MAX_REPORTED_ISSUES} more)"
            if len(issues) > MAX_REPORTED_ISSUES
            else ""
        )
        super().__init__(f"schema check failed: {shown}{more}")


@dataclass(frozen=True)
class ParsedBatch:
    rows: list[tuple]
    rows_fetched: int


def _type_ok(value: object, allowed: tuple[type, ...]) -> bool:
    if value is None:
        return True
    if isinstance(value, bool):  # bool is a subclass of int; never valid here
        return False
    return isinstance(value, allowed)


def parse_features(payload: bytes) -> ParsedBatch:
    doc = json.loads(payload)
    if not isinstance(doc, dict) or not isinstance(doc.get("features"), list):
        raise SchemaError(["payload is not a GeoJSON FeatureCollection"])

    issues: list[str] = []
    rows: list[tuple] = []
    for index, feature in enumerate(doc["features"]):
        where = f"feature[{index}]"
        if not isinstance(feature, dict):
            issues.append(f"{where}: not an object")
            continue
        event_id = feature.get("id")
        if "id" not in feature or not _type_ok(event_id, (str,)):
            issues.append(f"{where}: missing or non-string id")
        props = feature.get("properties")
        if not isinstance(props, dict):
            issues.append(f"{where}: missing properties")
            continue
        for name, allowed in PROPERTY_CONTRACT.items():
            if name not in props:
                issues.append(f"{where}: missing property {name!r}")
            elif not _type_ok(props[name], allowed):
                issues.append(f"{where}: property {name!r} has type {type(props[name]).__name__}")
        geometry = feature.get("geometry")
        coords = geometry.get("coordinates") if isinstance(geometry, dict) else None
        if not isinstance(coords, list) or len(coords) < 3:
            issues.append(f"{where}: geometry.coordinates must be [lon, lat, depth]")
            continue
        if not all(_type_ok(c, _NUMBER) for c in coords[:3]):
            issues.append(f"{where}: non-numeric coordinate")
            continue
        if issues:
            continue
        lon, lat, depth = coords[:3]
        rows.append(
            (
                event_id,
                props["time"],
                props["updated"],
                _float(lat),
                _float(lon),
                _float(depth),
                _float(props["mag"]),
                props["magType"],
                props["place"],
                props["type"],
                props["status"],
                props["tsunami"],
                props["sig"],
                props["net"],
                props["nst"],
                _float(props["gap"]),
                _float(props["rms"]),
            )
        )
    if issues:
        raise SchemaError(issues)
    return ParsedBatch(rows=rows, rows_fetched=len(doc["features"]))


def _float(value: object) -> float | None:
    return None if value is None else float(value)  # type: ignore[arg-type]
