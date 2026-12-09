"""Delivery worker, receipts, idempotent replay and crash recovery."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import psycopg

from shipnotify import get_receipt, register_notification
from shipnotify.outbox import sha256_text
from shipnotify.worker import accept_notification

from conftest import PYTEST_OLD_ID, wait_delivered  # type: ignore

_WORKSPACE = Path(__file__).resolve().parents[1]


def _register(dsn: str, station: str, key: str, text: str) -> None:
    conn = psycopg.connect(dsn)
    try:
        register_notification(conn, station, key, text)
        conn.commit()
    finally:
        conn.close()


def _inbox(dsn: str, station: str, key: str):
    conn = psycopg.connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT receipt_id, content, recipient_id, accepted_at FROM ship_notification_inbox "
                "WHERE station=%s AND notice_no=%s",
                (station, key),
            )
            return cur.fetchone()
    finally:
        conn.close()


def test_worker_delivers_and_receipt_is_stable(worker, dsns, run_id):
    key = f"dlv-{run_id}"
    text = f"投递测试文本 {run_id}，含中文与标点。"
    _register(dsns["ship"], "PYTEST", key, text)

    status = wait_delivered(dsns, "PYTEST", key, timeout=30)
    assert status is not None and status.is_delivered
    receipt = get_receipt(psycopg.connect(dsns["ship"]), "PYTEST", key)
    assert receipt is not None
    assert receipt.content == text
    assert receipt.content_hash == sha256_text(text)
    assert receipt.recipient_id == PYTEST_OLD_ID
    assert receipt.receipt_id

    row = _inbox(dsns["old"], "PYTEST", key)
    assert row is not None and str(row[0]) == receipt.receipt_id
    assert row[2] == PYTEST_OLD_ID

    # A second acceptance call (redelivery) returns the first receipt.
    rconn = psycopg.connect(dsns["old"])
    try:
        replay = accept_notification(
            rconn, station="PYTEST", notice_no=key, content=text,
            content_hash=sha256_text(text), recipient_id=PYTEST_OLD_ID,
        )
        assert replay.receipt_id == receipt.receipt_id
        assert replay.accepted_at == receipt.accepted_at
    finally:
        rconn.close()

    # Exactly one inbox row.
    conn = psycopg.connect(dsns["old"])
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM ship_notification_inbox WHERE station='PYTEST' AND notice_no=%s",
                (key,),
            )
            assert cur.fetchone()[0] == 1
    finally:
        conn.close()


def test_rolled_back_transaction_is_never_delivered(worker, dsns, run_id):
    key = f"dlv-rollback-{run_id}"
    conn = psycopg.connect(dsns["ship"])
    try:
        register_notification(conn, "PYTEST", key, "回滚内容")
        conn.rollback()
    finally:
        conn.close()
    time.sleep(1.0)
    assert _inbox(dsns["old"], "PYTEST", key) is None


def test_crash_after_recipient_commit_recovery(dsns, run_id, tmp_path):
    """Spawn the fault worker (os._exit after recipient commit), then recover."""
    key = f"crash-{run_id}"
    text = "崩溃恢复：收件库已提交但投递进程退出"
    _register(dsns["ship"], "PYTEST", key, text)

    env = os.environ.copy()
    env["PYTHONPATH"] = str(_WORKSPACE) + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONUNBUFFERED"] = "1"
    log = (tmp_path / "fault-worker.log").open("wb")
    fault = subprocess.Popen(
        [sys.executable, "-m", "shipnotify.cli", "worker",
         "--shipping-dsn", dsns["ship"], "--worker-id", f"pytest-fault-{run_id}",
         "--fault", "crash_after_recipient_commit", "--lease", "1"],
        stdout=log, stderr=subprocess.STDOUT, env=env, cwd=str(_WORKSPACE),
    )
    try:
        rc = fault.wait(timeout=30)
    finally:
        log.close()
    assert rc != 0, "fault worker must die non-zero"

    first = _inbox(dsns["old"], "PYTEST", key)
    assert first is not None, "recipient committed before the crash"
    first_receipt_id = str(first[0])

    # A fresh healthy worker recovers and replays to the pinned OLD recipient.
    log2 = (tmp_path / "recovery-worker.log").open("wb")
    recovery = subprocess.Popen(
        [sys.executable, "-m", "shipnotify.cli", "worker",
         "--shipping-dsn", dsns["ship"], "--worker-id", f"pytest-recover-{run_id}",
         "--lease", "1", "--poll", "0.02", "--refresh", "0.1"],
        stdout=log2, stderr=subprocess.STDOUT, env=env, cwd=str(_WORKSPACE),
    )
    try:
        status = wait_delivered(dsns, "PYTEST", key, timeout=40)
        assert status is not None and status.is_delivered
        assert status.receipt.receipt_id == first_receipt_id
        assert status.receipt.recipient_id == PYTEST_OLD_ID
    finally:
        recovery.terminate()
        try:
            recovery.wait(timeout=15)
        except subprocess.TimeoutExpired:
            recovery.kill()
        log2.close()

    after = _inbox(dsns["old"], "PYTEST", key)
    assert after is not None and str(after[0]) == first_receipt_id
    assert _inbox(dsns["new"], "PYTEST", key) is None
