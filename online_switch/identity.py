"""Helpers to identify which independent PostgreSQL instance served a query."""

from __future__ import annotations

from typing import Any

import psycopg

IDENTITY_SQL = """
SELECT
    COALESCE(NULLIF(current_setting('cluster_name', true), ''), 'unknown')
        AS instance_label,
    (SELECT system_identifier FROM pg_control_system()) AS system_identifier,
    host(inet_server_addr()) AS server_host,
    inet_server_port() AS server_port,
    pg_backend_pid() AS backend_pid,
    (SELECT count(*) FROM readonly_business) AS business_rows
"""


def identify_connection(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    """Return stable identity fields for the PostgreSQL server behind *conn*."""
    cur = conn.execute(IDENTITY_SQL)
    try:
        assert cur.description is not None
        columns = [column.name for column in cur.description]
        row = cur.fetchone()
    finally:
        cur.close()

    if row is None:  # pragma: no cover - the identity query always returns a row
        raise RuntimeError("identity query returned no row")

    result = dict(zip(columns, row, strict=True))
    result["system_identifier"] = str(result["system_identifier"])
    return result


def identity_key(identity: dict[str, Any]) -> str:
    """Return a compact, stable key for an instance identity record."""
    return f"{identity['instance_label']}:{identity['system_identifier']}"
