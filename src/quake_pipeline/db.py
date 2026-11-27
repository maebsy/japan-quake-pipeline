"""Small typed helpers around DuckDB query results."""

from __future__ import annotations

from typing import Any

import duckdb


def fetch_one(
    con: duckdb.DuckDBPyConnection, sql: str, params: list[Any] | dict[str, Any] | None = None
) -> tuple[Any, ...]:
    """Run a query that always returns exactly one row (an aggregate) and return that row."""
    row = con.execute(sql, params) if params is not None else con.execute(sql)
    result = row.fetchone()
    if result is None:
        raise RuntimeError(f"query returned no row: {sql.strip()[:80]}")
    return result
