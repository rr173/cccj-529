"""Online station cut-over with drain + old-recipient confirmation."""

from __future__ import annotations

import psycopg

from shipnotify import (
    get_receipt,
    perform_online_switch,
    register_notification,
)

from conftest import PYTEST_NEW_ID, PYTEST_OLD_ID, wait_delivered  # type: ignore


def _register(dsn: str, station: str, key: str, text: str) -> None:
    conn = psycopg.connect(dsn)
    try:
        register_notification(conn, station, key, text)
        conn.commit()
    finally:
        conn.close()


def test_online_switch_moves_new_traffic_and_preserves_old_receipts(worker, dsns, run_id):
    station = "PYTEST-SW"  # session topology routes it to PYTEST-OLD

    before_key = f"sw-before-{run_id}"
    _register(dsns["ship"], station, before_key, "切换前通知（应留在旧库回执）")
    st_before = wait_delivered(dsns, station, before_key, timeout=30)
    assert st_before.is_delivered and st_before.receipt.recipient_id == PYTEST_OLD_ID

    confirmation = perform_online_switch(
        dsns["ship"], station, PYTEST_NEW_ID,
        old_recipient_id=PYTEST_OLD_ID, drain_timeout=30.0, poll_interval=0.05,
    )
    assert confirmation.old_decommissionable is True
    assert confirmation.old_recipient_id == PYTEST_OLD_ID
    assert confirmation.new_recipient_id == PYTEST_NEW_ID
    assert confirmation.mismatches == []
    assert confirmation.old_receipts_verified >= 1

    # The route table now points at the new recipient.
    ship = psycopg.connect(dsns["ship"])
    try:
        with ship.cursor() as cur:
            cur.execute("SELECT recipient_id FROM ship_notify_route WHERE station=%s", (station,))
            assert cur.fetchone()[0] == PYTEST_NEW_ID
    finally:
        ship.close()

    after_key = f"sw-after-{run_id}"
    _register(dsns["ship"], station, after_key, "切换后通知（应进新库）")
    st_after = wait_delivered(dsns, station, after_key, timeout=30)
    assert st_after.is_delivered and st_after.receipt.recipient_id == PYTEST_NEW_ID

    # The pre-switch receipt is unchanged and still queryable via the shipping DB.
    old_receipt = get_receipt(psycopg.connect(dsns["ship"]), station, before_key)
    assert old_receipt is not None and old_receipt.recipient_id == PYTEST_OLD_ID
    assert old_receipt.content == "切换前通知（应留在旧库回执）"

    # Both recipient databases hold their respective rows.
    for dsn, key, expected_rid in [
        (dsns["old"], before_key, PYTEST_OLD_ID),
        (dsns["new"], after_key, PYTEST_NEW_ID),
    ]:
        conn = psycopg.connect(dsn)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT recipient_id, count(*) FROM ship_notification_inbox "
                    "WHERE station=%s AND notice_no=%s GROUP BY recipient_id",
                    (station, key),
                )
                rows = cur.fetchall()
            assert rows == [(expected_rid, 1)]
        finally:
            conn.close()

    # Switching again is idempotent-ish: moving back would require the old
    # endpoint to remain registered; here we just confirm the log was written.
    ship = psycopg.connect(dsns["ship"])
    try:
        with ship.cursor() as cur:
            cur.execute(
                "SELECT phase FROM ship_notify_switch_log "
                "WHERE station=%s ORDER BY id DESC LIMIT 1",
                (station,),
            )
            assert cur.fetchone()[0] == "confirmed"
    finally:
        ship.close()
