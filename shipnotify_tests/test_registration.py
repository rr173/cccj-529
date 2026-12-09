"""Registration semantics: idempotency, conflict, rollback reuse, key scoping."""

from __future__ import annotations

import pytest

from shipnotify import NotificationConflictError, get_delivery_status, register_notification
from shipnotify.outbox import normalize_notice_no, normalize_station, sha256_text


def test_normalizers():
    assert normalize_station("  EAST  ") == "EAST"
    assert normalize_notice_no(123) == "123"
    assert normalize_notice_no("123") == "123"
    assert normalize_notice_no("0001") == "0001"
    with pytest.raises(TypeError):
        normalize_notice_no(True)
    with pytest.raises(ValueError):
        normalize_notice_no("")
    assert sha256_text("a") == "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb"


def test_register_new_then_identical_reregister_is_idempotent(ship_conn, run_id):
    key = f"reg-idem-{run_id}"
    text = f"幂等重送内容 {run_id}"
    r1 = register_notification(ship_conn, "PYTEST", key, text)
    ship_conn.commit()
    assert r1.created is True
    assert r1.content_hash == sha256_text(text)

    r2 = register_notification(ship_conn, "PYTEST", key, text)
    ship_conn.commit()
    assert r2.created is False
    assert r2.id == r1.id

    with ship_conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM ship_notify_outbox WHERE station='PYTEST' AND notice_no=%s",
            (key,),
        )
        assert cur.fetchone()[0] == 1


def test_same_key_different_content_is_explicit_conflict(ship_conn, run_id):
    key = f"reg-conflict-{run_id}"
    register_notification(ship_conn, "PYTEST", key, "原始内容")
    ship_conn.commit()

    with pytest.raises(NotificationConflictError) as excinfo:
        register_notification(ship_conn, "PYTEST", key, "不同内容")
    assert excinfo.value.station == "PYTEST"
    assert excinfo.value.notice_no == key
    assert "conflict" in str(excinfo.value).lower() or "冲突" in str(excinfo.value)

    # The caller's transaction is still healthy and can be rolled back.
    with ship_conn.cursor() as cur:
        cur.execute("SELECT 1")
        assert cur.fetchone()[0] == 1
    ship_conn.rollback()

    status = get_delivery_status(ship_conn, "PYTEST", key)
    assert status is not None and status.content == "原始内容"


def test_rollback_frees_the_notice_number(dsns, ship_conn, run_id):
    key = f"reg-rollback-{run_id}"
    register_notification(ship_conn, "PYTEST", key, "应当回滚的内容")
    ship_conn.rollback()

    import psycopg
    conn = psycopg.connect(dsns["ship"])
    try:
        assert get_delivery_status(conn, "PYTEST", key) is None
    finally:
        conn.close()

    # The number is immediately reusable by a later committed registration.
    r = register_notification(ship_conn, "PYTEST", key, "合法的新内容")
    ship_conn.commit()
    assert r.created is True and r.content == "合法的新内容"


def test_same_notice_number_independent_per_station(ship_conn, run_id):
    shared = f"shared-{run_id}"
    r_e = register_notification(ship_conn, "PYTEST-E", shared, "东站文本")
    r_w = register_notification(ship_conn, "PYTEST-W", shared, "西站文本")
    ship_conn.commit()
    assert r_e.id != r_w.id
    assert r_e.station == "PYTEST-E" and r_w.station == "PYTEST-W"


def test_invalid_arguments(ship_conn):
    with pytest.raises(TypeError):
        register_notification(ship_conn, "PYTEST", 1, 123)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        register_notification(ship_conn, "   ", "1", "x")
