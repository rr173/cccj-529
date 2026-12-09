"""Concurrency: parallel registrars and competing claim workers."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import psycopg

from shipnotify import configure_route, register_notification
from shipnotify.worker import DeliveryWorker

from conftest import PYTEST_OLD_ID  # type: ignore


def test_concurrent_unique_registrations_all_succeed(dsns, run_id):
    station = "PYTEST-CONC-REG"
    ship = psycopg.connect(dsns["ship"])
    try:
        configure_route(ship, station, PYTEST_OLD_ID, updated_by="pytest-conc")
        ship.commit()
    finally:
        ship.close()

    n_threads = 12
    per_thread = 25
    errors: list[BaseException] = []

    def worker(t: int) -> None:
        conn = psycopg.connect(dsns["ship"])
        try:
            for i in range(per_thread):
                key = f"{run_id}-t{t}-k{i}"
                register_notification(conn, station, key, f"并发登记 {run_id} {t}-{i}")
                conn.commit()
        except BaseException as exc:  # noqa: BLE001 - collected for assertion
            errors.append(exc)
            try:
                conn.rollback()
            except Exception:
                pass
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=n_threads) as pool:
        list(pool.map(worker, range(n_threads)))

    assert errors == [], f"concurrent registrations failed: {errors[:3]}"
    conn = psycopg.connect(dsns["ship"])
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM ship_notify_outbox WHERE station=%s AND notice_no LIKE %s",
                (station, f"{run_id}-%"),
            )
            assert cur.fetchone()[0] == n_threads * per_thread
    finally:
        conn.close()


def test_same_key_same_content_under_race_yields_one_row(dsns, run_id):
    station = "PYTEST"
    key = f"race-same-{run_id}"
    text = "完全相同的重送内容"
    errors: list[BaseException] = []

    def register() -> None:
        conn = psycopg.connect(dsns["ship"])
        try:
            register_notification(conn, station, key, text)
            conn.commit()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            conn.close()

    threads = [threading.Thread(target=register) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == [], f"same-content racing registrations must all succeed: {errors[:3]}"
    conn = psycopg.connect(dsns["ship"])
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM ship_notify_outbox WHERE station=%s AND notice_no=%s",
                (station, key),
            )
            assert cur.fetchone()[0] == 1
    finally:
        conn.close()


def test_two_workers_deliver_batch_without_duplicate_receipts(dsns, run_id):
    station = f"PYCONC{run_id[:8].upper()}"
    ship = psycopg.connect(dsns["ship"])
    try:
        configure_route(ship, station, PYTEST_OLD_ID, updated_by="pytest-conc-worker")
        ship.commit()
    finally:
        ship.close()

    total = 200

    # Register the batch with a small thread pool.
    def register_one(i: int) -> None:
        conn = psycopg.connect(dsns["ship"])
        try:
            register_notification(conn, station, f"batch-{i:04d}", f"批量并发投递 {run_id} {i}")
            conn.commit()
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(register_one, range(total)))

    stops = [threading.Event(), threading.Event()]
    workers = [
        DeliveryWorker(dsns["ship"], poll_interval=0.01, batch_size=25,
                       lease_seconds=5.0, route_refresh_interval=0.1,
                       worker_id=f"pytest-conc-w{idx}-{run_id}", auto_recover=False)
        for idx in range(2)
    ]
    threads = []
    for w, evt in zip(workers, stops):
        w.start()
        t = threading.Thread(target=w.run_forever, args=(evt,), daemon=True)
        t.start()
        threads.append(t)

    try:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            conn = psycopg.connect(dsns["ship"])
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT count(*) FROM ship_notify_outbox "
                        "WHERE station=%s AND status='delivered'",
                        (station,),
                    )
                    delivered = cur.fetchone()[0]
            finally:
                conn.close()
            if delivered == total:
                break
            time.sleep(0.2)
        assert delivered == total, f"only {delivered}/{total} delivered"
    finally:
        for evt in stops:
            evt.set()
        for t in threads:
            t.join(timeout=10)
        for w in workers:
            w.close()

    old = psycopg.connect(dsns["old"])
    try:
        with old.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM ship_notification_inbox WHERE station=%s",
                (station,),
            )
            assert cur.fetchone()[0] == total
            cur.execute(
                "SELECT count(*) FROM (SELECT notice_no FROM ship_notification_inbox "
                "WHERE station=%s GROUP BY notice_no HAVING count(*) > 1) d",
                (station,),
            )
            assert cur.fetchone()[0] == 0
    finally:
        old.close()
