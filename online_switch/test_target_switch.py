"""Integration tests for synchronous ConnectionPool online target switching.

These tests require two independent PostgreSQL instances.  They are skipped
when the DSN environment variables are not configured.  The container
acceptance harness in ``acceptance_client.py`` exercises the same guarantees
at higher concurrency and writes JSONL evidence.
"""

from __future__ import annotations

import os
import threading
import time
from typing import Any

import pytest
import psycopg

import psycopg_pool
from psycopg_pool import PoolClosed

from identity import identify_connection

OLD_DSN = os.environ.get(
    "POOL_SWITCH_OLD_DSN", "postgresql://postgres@127.0.0.1:55442/postgres"
)
NEW_DSN = os.environ.get(
    "POOL_SWITCH_NEW_DSN", "postgresql://postgres@127.0.0.1:55443/postgres"
)
OLD_LABEL = os.environ.get("POOL_SWITCH_OLD_LABEL", "pg-old")
NEW_LABEL = os.environ.get("POOL_SWITCH_NEW_LABEL", "pg-new")


@pytest.fixture(scope="module")
def databases() -> None:
    try:
        with psycopg.connect(OLD_DSN, connect_timeout=3) as old:
            old_id = identify_connection(old)
        with psycopg.connect(NEW_DSN, connect_timeout=3) as new:
            new_id = identify_connection(new)
    except Exception as exc:  # pragma: no cover - environment guard
        pytest.skip(f"two target PostgreSQL instances are unavailable: {exc}")

    assert old_id["instance_label"] == OLD_LABEL
    assert new_id["instance_label"] == NEW_LABEL
    assert old_id["system_identifier"] != new_id["system_identifier"]


def _wait_for_waiters(pool: psycopg_pool.ConnectionPool[Any], count: int = 1) -> None:
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        with pool._lock:
            waiting = len(pool._waiting)
        if waiting >= count:
            return
        time.sleep(0.01)
    raise AssertionError(f"expected {count} waiters, got {waiting}")


def test_switch_evicts_idle_connections_and_serves_new_target(databases: None) -> None:
    with psycopg_pool.ConnectionPool(
        OLD_DSN,
        min_size=2,
        max_size=2,
        open=True,
        timeout=5.0,
        num_workers=1,
        name="pytest-switch-idle",
    ) as pool:
        pool.wait(timeout=10.0)

        old_identities = []
        for _ in range(2):
            with pool.connection(timeout=5.0) as conn:
                old_identities.append(identify_connection(conn))
        assert {item["instance_label"] for item in old_identities} == {OLD_LABEL}

        result = pool.switch_target(NEW_DSN)
        new_system_id = identify_connection(
            psycopg.connect(NEW_DSN, connect_timeout=3)
        )["system_identifier"]
        assert result.generation == 1
        assert result.conninfo == NEW_DSN
        assert result.evicted_connections == 2
        assert result.waiting_clients == 0
        assert pool.target_generation == 1
        assert pool.conninfo == NEW_DSN

        for _ in range(6):
            with pool.connection(timeout=10.0) as conn:
                identity = identify_connection(conn)
            assert identity["instance_label"] == NEW_LABEL
            assert identity["system_identifier"] == new_system_id


def _new_system_id() -> str:
    with psycopg.connect(NEW_DSN, connect_timeout=3) as conn:
        return identify_connection(conn)["system_identifier"]


def test_switch_kwargs_only_can_change_host(databases: None) -> None:
    new_parts = psycopg.conninfo.conninfo_to_dict(NEW_DSN)
    with psycopg_pool.ConnectionPool(
        OLD_DSN, min_size=1, max_size=1, open=True, name="pytest-kwargs-switch"
    ) as pool:
        pool.wait(timeout=10.0)
        result = pool.switch_target(
            kwargs={
                "host": new_parts.get("host", "127.0.0.1"),
                "port": int(new_parts.get("port", "5432")),
                "dbname": new_parts.get("dbname", "postgres"),
                "application_name": "pytest-kwargs-cutover",
            }
        )
        assert result.conninfo == OLD_DSN  # conninfo is retained
        assert pool.kwargs["application_name"] == "pytest-kwargs-cutover"
        with pool.connection(timeout=10.0) as conn:
            identity = identify_connection(conn)
            app_name = conn.execute("SHOW application_name").fetchone()[0]
        assert identity["instance_label"] == NEW_LABEL
        assert app_name == "pytest-kwargs-cutover"


def test_switch_with_occupied_connection_and_waiting_client(databases: None) -> None:
    pool = psycopg_pool.ConnectionPool(
        OLD_DSN,
        min_size=1,
        max_size=1,
        open=True,
        timeout=10.0,
        num_workers=2,
        name="pytest-switch-fence",
    )
    errors: list[BaseException] = []
    records: dict[str, dict[str, Any]] = {}
    records_lock = threading.Lock()

    def remember(role: str, record: dict[str, Any]) -> None:
        with records_lock:
            records[role] = record

    try:
        pool.wait(timeout=10.0)
        occupant_ready = threading.Event()
        occupant_done = threading.Event()

        def occupant() -> None:
            record: dict[str, Any] = {"ok": False, "identity": None, "error": None}
            conn = None
            try:
                conn = pool.getconn(timeout=10.0)
                record["identity"] = identify_connection(conn)
                occupant_ready.set()
                conn.execute("SELECT pg_sleep(0.25)")
                record["ok"] = True
            except BaseException as exc:  # noqa: BLE001
                record["error"] = exc
                occupant_ready.set()
            finally:
                remember("occupant", record)
                if conn is not None:
                    pool.putconn(conn)
                occupant_done.set()

        def waiter(role: str, after_confirm: bool) -> None:
            record: dict[str, Any] = {
                "ok": False,
                "identity": None,
                "error": None,
                "started_monotonic": time.monotonic(),
                "after_confirm": after_confirm,
            }
            try:
                with pool.connection(timeout=10.0) as conn:
                    record["identity"] = identify_connection(conn)
                record["ok"] = True
            except BaseException as exc:  # noqa: BLE001
                record["error"] = exc
                errors.append(exc)
            finally:
                remember(role, record)

        occupant_thread = threading.Thread(target=occupant)
        waiter_thread = threading.Thread(target=waiter, args=("waiting", False))
        occupant_thread.start()
        assert occupant_ready.wait(10.0)

        waiter_thread.start()
        _wait_for_waiters(pool, 1)
        with pool._lock:
            assert len(pool._pool) == 0
            assert len(pool._waiting) == 1

        confirmed_at = time.monotonic()
        result = pool.switch_target(NEW_DSN)
        confirmed_at = time.monotonic()
        assert result.generation == 1
        assert result.waiting_clients == 1

        post_thread = threading.Thread(target=waiter, args=("post", True))
        post_thread.start()

        occupant_thread.join(15.0)
        waiter_thread.join(15.0)
        post_thread.join(15.0)
        assert not occupant_thread.is_alive()
        assert not waiter_thread.is_alive()
        assert not post_thread.is_alive()

        assert errors == []
        assert records["occupant"]["ok"]
        assert records["occupant"]["identity"]["instance_label"] == OLD_LABEL
        assert records["waiting"]["ok"]
        assert records["waiting"]["identity"]["instance_label"] == NEW_LABEL
        assert records["post"]["ok"]
        assert records["post"]["started_monotonic"] >= confirmed_at
        assert records["post"]["identity"]["instance_label"] == NEW_LABEL
    finally:
        pool.close(timeout=10.0)


def test_concurrent_requests_during_switch_have_no_errors_after_cutover(
    databases: None,
) -> None:
    records: list[dict[str, Any]] = []
    lock = threading.Lock()
    stop = threading.Event()

    with psycopg_pool.ConnectionPool(
        OLD_DSN,
        min_size=2,
        max_size=6,
        open=True,
        timeout=10.0,
        num_workers=2,
        name="pytest-switch-load",
    ) as pool:
        pool.wait(timeout=10.0)

        def worker(worker_id: int) -> None:
            while not stop.is_set():
                started = time.monotonic()
                record: dict[str, Any] = {
                    "worker": worker_id,
                    "started_monotonic": started,
                    "ok": False,
                    "identity": None,
                    "error": None,
                }
                try:
                    with pool.connection(timeout=10.0) as conn:
                        record["identity"] = identify_connection(conn)
                    record["ok"] = True
                except BaseException as exc:  # noqa: BLE001
                    record["error"] = repr(exc)
                finally:
                    with lock:
                        records.append(record)
                time.sleep(0.002)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
        for thread in threads:
            thread.start()
        time.sleep(1.0)

        result = pool.switch_target(NEW_DSN)
        confirmed_at = time.monotonic()
        assert result.generation == 1

        time.sleep(2.0)
        stop.set()
        for thread in threads:
            thread.join(15.0)

    failures = [record for record in records if not record["ok"]]
    assert failures == []
    assert any(
        record["identity"] and record["identity"]["instance_label"] == OLD_LABEL
        for record in records
    )
    post = [record for record in records if record["started_monotonic"] >= confirmed_at]
    assert post
    assert all(
        record["identity"] and record["identity"]["instance_label"] == NEW_LABEL
        for record in post
    )


def test_close_wakes_waiters_and_reclaims_checked_out_connection(
    databases: None,
) -> None:
    pool = psycopg_pool.ConnectionPool(
        OLD_DSN,
        min_size=1,
        max_size=1,
        open=True,
        timeout=5.0,
        num_workers=1,
        name="pytest-close-wake",
    )
    pool.wait(timeout=10.0)

    closed_connections: list[psycopg.Connection[Any]] = []
    original_close = pool._close_connection

    def spy_close(conn: psycopg.Connection[Any]) -> None:
        closed_connections.append(conn)
        original_close(conn)

    pool._close_connection = spy_close  # type: ignore[method-assign]

    held = pool.getconn(timeout=5.0)
    try:
        assert identify_connection(held)["instance_label"] == OLD_LABEL
        waiter_errors: list[BaseException] = []
        waiter_done = threading.Event()

        def waiter() -> None:
            try:
                with pool.connection(timeout=10.0):
                    pass
            except BaseException as exc:  # noqa: BLE001
                waiter_errors.append(exc)
            finally:
                waiter_done.set()

        waiter_thread = threading.Thread(target=waiter, name="close-waiter")
        waiter_thread.start()
        _wait_for_waiters(pool, 1)

        pool.close(timeout=10.0)
        assert waiter_done.wait(5.0)
        waiter_thread.join(5.0)
        assert len(waiter_errors) == 1
        assert isinstance(waiter_errors[0], PoolClosed)
        assert held.closed is False  # checked-out requests are not killed early

        # The checked-out connection is reclaimed when it is returned after
        # close(); the waiter was already woken with PoolClosed.
        pool.putconn(held)
        assert held.closed is True
        assert held in closed_connections
        assert all(conn.closed for conn in closed_connections)
    finally:
        if not pool.closed:
            pool.close(timeout=10.0)


def test_close_reclaims_idle_connections(databases: None) -> None:
    pool = psycopg_pool.ConnectionPool(
        OLD_DSN,
        min_size=2,
        max_size=2,
        open=True,
        timeout=5.0,
        num_workers=1,
        name="pytest-close-idle",
    )
    pool.wait(timeout=10.0)

    closed_connections: list[psycopg.Connection[Any]] = []
    original_close = pool._close_connection

    def spy_close(conn: psycopg.Connection[Any]) -> None:
        closed_connections.append(conn)
        original_close(conn)

    pool._close_connection = spy_close  # type: ignore[method-assign]

    pool.close(timeout=10.0)
    assert len(closed_connections) >= 2
    assert all(conn.closed for conn in closed_connections)


def test_switch_then_close_wakes_waiter_and_reclaims_occupant(
    databases: None,
) -> None:
    pool = psycopg_pool.ConnectionPool(
        OLD_DSN,
        min_size=1,
        max_size=1,
        open=True,
        timeout=5.0,
        num_workers=1,
        name="pytest-switch-close",
    )
    pool.wait(timeout=10.0)

    occupant_ready = threading.Event()
    release_occupant = threading.Event()
    occupant_errors: list[BaseException] = []
    held: dict[str, psycopg.Connection[Any]] = {}
    waiter_errors: list[BaseException] = []
    waiter_done = threading.Event()

    def occupant() -> None:
        conn = None
        try:
            conn = pool.getconn(timeout=5.0)
            held["conn"] = conn
            assert identify_connection(conn)["instance_label"] == OLD_LABEL
            occupant_ready.set()
            assert release_occupant.wait(5.0)
        except BaseException as exc:  # noqa: BLE001
            occupant_errors.append(exc)
        finally:
            if conn is not None:
                pool.putconn(conn)

    def waiter() -> None:
        try:
            with pool.connection(timeout=10.0):
                pass
        except BaseException as exc:  # noqa: BLE001
            waiter_errors.append(exc)
        finally:
            waiter_done.set()

    occupant_thread = threading.Thread(target=occupant)
    waiter_thread = threading.Thread(target=waiter)
    occupant_thread.start()
    assert occupant_ready.wait(5.0)
    waiter_thread.start()
    _wait_for_waiters(pool, 1)

    switch_result = pool.switch_target(NEW_DSN)
    assert switch_result.generation == 1
    assert switch_result.waiting_clients == 1

    pool.close(timeout=10.0)
    assert waiter_done.wait(5.0)
    waiter_thread.join(5.0)
    assert len(waiter_errors) == 1
    assert isinstance(waiter_errors[0], PoolClosed)

    release_occupant.set()
    occupant_thread.join(5.0)
    assert not occupant_thread.is_alive()
    assert occupant_errors == []
    assert held["conn"].closed is True


def test_switch_after_close_is_rejected(databases: None) -> None:
    with psycopg_pool.ConnectionPool(
        OLD_DSN, min_size=1, max_size=1, open=True, name="pytest-closed-switch"
    ) as pool:
        pool.wait(timeout=10.0)
    with pytest.raises(PoolClosed):
        pool.switch_target(NEW_DSN)


def test_switch_requires_a_target(databases: None) -> None:
    with psycopg_pool.ConnectionPool(
        OLD_DSN, min_size=1, max_size=1, open=True, name="pytest-bad-switch"
    ) as pool:
        pool.wait(timeout=10.0)
        with pytest.raises(ValueError):
            pool.switch_target()
