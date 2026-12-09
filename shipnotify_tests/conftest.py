"""Pytest fixtures for the shipnotify component suite.

The tests target three live PostgreSQL instances (the same topology as
deploy/docker-compose.yml).  Defaults point at the local high-port clusters
used during development; override with --ship-dsn/--old-dsn/--new-dsn or the
SHIP_DSN/OLD_DSN/NEW_DSN environment variables.

Tests isolate their data with unique station/key prefixes and use dedicated
``PYTEST-OLD`` / ``PYTEST-NEW`` recipient directory entries, so they are
independent of the acceptance scenario's EAST/WEST state.
"""

from __future__ import annotations

import os
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Iterator

import pytest
import psycopg

_WORKSPACE = Path(__file__).resolve().parents[1]
if str(_WORKSPACE) not in sys.path:
    sys.path.insert(0, str(_WORKSPACE))

from shipnotify import (  # noqa: E402
    configure_recipient,
    configure_route,
    ensure_recipient_schema,
    ensure_shipping_schema,
    get_delivery_status,
)
from shipnotify.schema import ensure_shipment_schema  # noqa: E402
from shipnotify.worker import DeliveryWorker  # noqa: E402

DEFAULT_SHIP = "postgresql://postgres@127.0.0.1:55431/shipdb"
DEFAULT_OLD = "postgresql://postgres@127.0.0.1:55432/recvdb"
DEFAULT_NEW = "postgresql://postgres@127.0.0.1:55433/recvdb"

PYTEST_OLD_ID = "PYTEST-OLD"
PYTEST_NEW_ID = "PYTEST-NEW"


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption("--ship-dsn", default=os.environ.get("SHIP_DSN", DEFAULT_SHIP))
    parser.addoption("--old-dsn", default=os.environ.get("OLD_DSN", DEFAULT_OLD))
    parser.addoption("--new-dsn", default=os.environ.get("NEW_DSN", DEFAULT_NEW))


@pytest.fixture(scope="session")
def dsns(pytestconfig: pytest.Config) -> dict[str, str]:
    return {
        "ship": pytestconfig.getoption("--ship-dsn"),
        "old": pytestconfig.getoption("--old-dsn"),
        "new": pytestconfig.getoption("--new-dsn"),
    }


@pytest.fixture(scope="session", autouse=True)
def topology(dsns: dict[str, str]) -> Iterator[None]:
    """Ensure schemas and the isolated pytest routing entries exist."""
    ship = psycopg.connect(dsns["ship"])
    old = psycopg.connect(dsns["old"])
    new = psycopg.connect(dsns["new"])
    try:
        ensure_shipping_schema(ship)
        ensure_shipment_schema(ship)
        ensure_recipient_schema(old)
        ensure_recipient_schema(new)
        configure_recipient(ship, PYTEST_OLD_ID, dsns["old"], label="pytest old")
        configure_recipient(ship, PYTEST_NEW_ID, dsns["new"], label="pytest new")
        # Stations used by the suite.
        for station, rid in [
            ("PYTEST", PYTEST_OLD_ID),
            ("PYTEST-E", PYTEST_OLD_ID),
            ("PYTEST-W", PYTEST_NEW_ID),
            ("PYTEST-SW", PYTEST_OLD_ID),
        ]:
            configure_route(ship, station, rid, updated_by="pytest")
        ship.commit()
        old.commit()
        new.commit()
    finally:
        ship.close()
        old.close()
        new.close()
    yield


@pytest.fixture()
def run_id() -> str:
    return uuid.uuid4().hex[:10]


@pytest.fixture()
def ship_conn(dsns: dict[str, str]) -> Iterator[psycopg.Connection]:
    conn = psycopg.connect(dsns["ship"])
    try:
        yield conn
    finally:
        conn.close()


def wait_delivered(dsns: dict[str, str], station: str, notice_no: str,
                   timeout: float = 30.0) -> object:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        conn = psycopg.connect(dsns["ship"])
        try:
            st = get_delivery_status(conn, station, notice_no)
            if st is not None and st.status in ("delivered", "failed"):
                return st
        finally:
            conn.close()
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for delivery of {station}/{notice_no}")


@pytest.fixture()
def worker(dsns: dict[str, str]) -> Iterator[DeliveryWorker]:
    w = DeliveryWorker(
        dsns["ship"],
        poll_interval=0.02,
        batch_size=50,
        lease_seconds=2.0,
        route_refresh_interval=0.1,
        worker_id=f"pytest-worker-{uuid.uuid4().hex[:6]}",
        auto_recover=True,
    )
    stop = threading.Event()
    w.start()
    thread = threading.Thread(target=w.run_forever, args=(stop,), daemon=True)
    thread.start()
    try:
        yield w
    finally:
        stop.set()
        thread.join(timeout=10)
        w.close()
