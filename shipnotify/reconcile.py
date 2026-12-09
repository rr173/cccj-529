"""Cross-database reconciliation between the shipping outbox and recipients.

The reconciler connects to the shipping database and every registered
recipient database and verifies, for each ``(station, notice_no)``:

* every delivered outbox row has a complete first-acceptance receipt and the
  matching inbox row in the receipt's recipient database (same receipt id,
  content hash and logical recipient label);
* every recipient inbox row is backed by one committed shipping outbox row;
* no outbox row is in a terminal failed state;
* the current station routes are all configured.

It produces a JSON-serializable :class:`ReconcileReport` used by the acceptance
driver and by operators to prove attribution and first-acceptance results
across the old/new recipient cut-over.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg

from .model import STATUS_DELIVERED, STATUS_FAILED, STATUS_IN_FLIGHT, STATUS_QUEUED

logger = logging.getLogger("shipnotify.reconcile")


def redact_dsn(dsn: str) -> str:
    """Hide passwords in a libpq connection string / keyword DSN."""
    dsn = re.sub(r"(://[^:/@\s]+:)[^@\s]+(@)", r"\1***\2", dsn)
    dsn = re.sub(r"(password\s*=\s*)'?[^\s']+'?", r"\1***", dsn, flags=re.IGNORECASE)
    return dsn


@dataclasses.dataclass
class RecipientReport:
    recipient_id: str
    dsn: str
    label: str
    instance_id: str | None
    inbox_rows: int
    matched_receipts: int
    reachable: bool
    error: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass
class ReconcileReport:
    generated_at: str
    shipping_dsn: str
    outbox_total: int
    delivered_total: int
    queued_total: int
    in_flight_total: int
    failed_total: int
    route_map: dict[str, str]
    recipients: list[RecipientReport]
    mismatches: list[dict[str, Any]]
    unfinished: list[dict[str, Any]]
    ok: bool
    all_delivered: bool

    def as_dict(self) -> dict[str, Any]:
        return {
            "generated_at": self.generated_at,
            "shipping_dsn": self.shipping_dsn,
            "outbox_total": self.outbox_total,
            "delivered_total": self.delivered_total,
            "queued_total": self.queued_total,
            "in_flight_total": self.in_flight_total,
            "failed_total": self.failed_total,
            "route_map": self.route_map,
            "recipients": [r.as_dict() for r in self.recipients],
            "mismatches": self.mismatches,
            "unfinished": self.unfinished,
            "ok": self.ok,
            "all_delivered": self.all_delivered,
        }

    def to_json(self, *, indent: int = 2, ensure_ascii: bool = False) -> str:
        return json.dumps(self.as_dict(), indent=indent, ensure_ascii=ensure_ascii)

    def write_json(self, path: str | Path) -> Path:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(self.to_json(), encoding="utf-8")
        return path


def _load_outbox(ship_conn: "psycopg.Connection") -> list[tuple[Any, ...]]:
    with ship_conn.cursor() as cur:
        cur.execute(
            """
            SELECT station, notice_no, content, content_hash, status, attempts,
                   target_recipient_id, receipt_recipient_id, receipt_id,
                   receipt_content, receipt_accepted_at, last_error, created_at
            FROM ship_notify_outbox
            ORDER BY id
            """
        )
        return cur.fetchall()


def reconcile(
    shipping_dsn: str,
    *,
    recipient_dsns: dict[str, str] | None = None,
    stations: list[str] | None = None,
) -> ReconcileReport:
    """Run the full cross-database reconciliation.

    ``recipient_dsns`` optionally overrides/augments the DSNs stored in the
    shipping ``ship_notify_recipient`` directory (keyed by recipient id).
    """
    generated_at = datetime.now(timezone.utc).isoformat()
    overrides = recipient_dsns or {}
    station_filter = set(stations) if stations else None
    mismatches: list[dict[str, Any]] = []
    unfinished: list[dict[str, Any]] = []

    ship = psycopg.connect(shipping_dsn, connect_timeout=10, application_name="shipnotify-reconcile")
    try:
        with ship.cursor() as cur:
            cur.execute(
                "SELECT recipient_id, label, dsn, instance_id "
                "FROM ship_notify_recipient ORDER BY recipient_id"
            )
            directory = {r[0]: {"label": r[1] or "", "dsn": r[2], "instance_id": r[3]}
                         for r in cur.fetchall()}
            cur.execute("SELECT station, recipient_id FROM ship_notify_route ORDER BY station")
            route_map = {r[0]: r[1] for r in cur.fetchall()}

        rows = _load_outbox(ship)
        if station_filter is not None:
            rows = [r for r in rows if r[0] in station_filter]

        counts = {STATUS_DELIVERED: 0, STATUS_QUEUED: 0, STATUS_IN_FLIGHT: 0, STATUS_FAILED: 0}
        # outbox key -> row for attribution checks
        outbox_by_key: dict[tuple[str, str], tuple[Any, ...]] = {}
        for r in rows:
            status = r[4]
            counts[status] = counts.get(status, 0) + 1
            key = (r[0], str(r[1]))
            outbox_by_key[key] = r
            if status in (STATUS_QUEUED, STATUS_IN_FLIGHT):
                unfinished.append({
                    "station": r[0], "notice_no": str(r[1]), "status": status,
                    "attempts": r[5], "target_recipient_id": r[6],
                    "last_error": r[12],
                })
            elif status == STATUS_FAILED:
                mismatches.append({
                    "kind": "outbox_terminal_failed",
                    "station": r[0], "notice_no": str(r[1]),
                    "last_error": r[12],
                })

        # Integrity of delivered receipts against their declared recipient.
        delivered_by_recipient: dict[str, list[tuple[Any, ...]]] = {}
        for r in rows:
            if r[4] != STATUS_DELIVERED:
                continue
            (station, no, content, chash, status, attempts, target,
             recpid, rid, rcontent, raccepted, last_error, created) = r
            if not recpid or not rid:
                mismatches.append({
                    "kind": "delivered_without_receipt",
                    "station": station, "notice_no": str(no),
                })
                continue
            delivered_by_recipient.setdefault(recpid, []).append(r)

        recipient_reports: list[RecipientReport] = []
        all_recipient_ids = sorted(set(directory) | set(overrides))
        for rid in all_recipient_ids:
            dsn = overrides.get(rid) or directory.get(rid, {}).get("dsn")
            label = directory.get(rid, {}).get("label", "")
            if not dsn:
                recipient_reports.append(RecipientReport(
                    recipient_id=rid, dsn="", label=label, instance_id=None,
                    inbox_rows=0, matched_receipts=0, reachable=False,
                    error="no DSN configured",
                ))
                mismatches.append({"kind": "recipient_without_dsn", "recipient_id": rid})
                continue
            rec = None
            try:
                rec = psycopg.connect(dsn, connect_timeout=8,
                                      application_name="shipnotify-reconcile")
                with rec.cursor() as cur:
                    cur.execute(
                        "SELECT station, notice_no, content_hash, receipt_id, "
                        "recipient_id, instance_id FROM ship_notification_inbox"
                    )
                    inbox = cur.fetchall()
                    cur.execute("SELECT system_identifier FROM pg_control_system()")
                    sysid_row = cur.fetchone()
                    instance_id = str(sysid_row[0]) if sysid_row and sysid_row[0] else None
            except Exception as exc:  # noqa: BLE001 - report unreachable recipients
                logger.warning("reconcile: recipient %s unreachable: %s", rid, exc)
                recipient_reports.append(RecipientReport(
                    recipient_id=rid, dsn=redact_dsn(dsn), label=label,
                    instance_id=directory.get(rid, {}).get("instance_id"),
                    inbox_rows=0, matched_receipts=0, reachable=False,
                    error=f"{type(exc).__name__}: {exc}",
                ))
                mismatches.append({
                    "kind": "recipient_unreachable", "recipient_id": rid,
                    "error": f"{type(exc).__name__}: {exc}",
                })
                continue
            finally:
                if rec is not None:
                    rec.close()

            inbox_by_key = {(i[0], str(i[1])): i for i in inbox}
            matched = 0
            for o in delivered_by_recipient.get(rid, []):
                key = (o[0], str(o[1]))
                ir = inbox_by_key.get(key)
                if ir is None:
                    mismatches.append({
                        "kind": "missing_in_recipient", "recipient_id": rid,
                        "station": o[0], "notice_no": str(o[1]),
                        "receipt_id": str(o[8]),
                    })
                    continue
                matched += 1
                if str(ir[3]) != str(o[8]):
                    mismatches.append({
                        "kind": "receipt_id_mismatch", "recipient_id": rid,
                        "station": o[0], "notice_no": str(o[1]),
                        "shipping_receipt_id": str(o[8]),
                        "recipient_receipt_id": str(ir[3]),
                    })
                if ir[2] != o[3]:
                    mismatches.append({
                        "kind": "content_hash_mismatch", "recipient_id": rid,
                        "station": o[0], "notice_no": str(o[1]),
                    })
                if ir[4] != rid:
                    mismatches.append({
                        "kind": "recipient_label_mismatch", "recipient_id": rid,
                        "station": o[0], "notice_no": str(o[1]),
                        "shipping_label": rid, "inbox_label": ir[4],
                    })

            for key, ir in inbox_by_key.items():
                if key not in outbox_by_key:
                    mismatches.append({
                        "kind": "orphan_inbox_row", "recipient_id": rid,
                        "station": key[0], "notice_no": key[1],
                        "receipt_id": str(ir[3]),
                    })
                else:
                    o = outbox_by_key[key]
                    if o[4] != STATUS_DELIVERED or o[7] != rid:
                        mismatches.append({
                            "kind": "inbox_without_matching_receipt", "recipient_id": rid,
                            "station": key[0], "notice_no": key[1],
                            "outbox_status": o[4], "outbox_receipt_recipient": o[7],
                        })

            recipient_reports.append(RecipientReport(
                recipient_id=rid, dsn=redact_dsn(dsn), label=label,
                instance_id=instance_id, inbox_rows=len(inbox),
                matched_receipts=matched, reachable=True,
            ))

        for station, rid in route_map.items():
            if rid not in directory and rid not in overrides:
                mismatches.append({
                    "kind": "route_to_unknown_recipient",
                    "station": station, "recipient_id": rid,
                })

        all_delivered = counts[STATUS_QUEUED] == 0 and counts[STATUS_IN_FLIGHT] == 0
        return ReconcileReport(
            generated_at=generated_at,
            shipping_dsn=redact_dsn(shipping_dsn),
            outbox_total=len(rows),
            delivered_total=counts[STATUS_DELIVERED],
            queued_total=counts[STATUS_QUEUED],
            in_flight_total=counts[STATUS_IN_FLIGHT],
            failed_total=counts[STATUS_FAILED],
            route_map=route_map,
            recipients=recipient_reports,
            mismatches=mismatches,
            unfinished=unfinished[:100],
            ok=not mismatches,
            all_delivered=all_delivered,
        )
    finally:
        ship.close()


def render_report(report: ReconcileReport) -> str:
    """Human-readable reconciliation summary."""
    lines: list[str] = []
    lines.append("=" * 72)
    lines.append("SHIP NOTIFY RECONCILIATION REPORT")
    lines.append(f"generated_at : {report.generated_at}")
    lines.append(f"shipping dsn : {report.shipping_dsn}")
    lines.append(
        f"outbox       : total={report.outbox_total} "
        f"delivered={report.delivered_total} queued={report.queued_total} "
        f"in_flight={report.in_flight_total} failed={report.failed_total}"
    )
    lines.append(f"routes       : {json.dumps(report.route_map, ensure_ascii=False, sort_keys=True)}")
    for r in report.recipients:
        status = "reachable" if r.reachable else f"UNREACHABLE ({r.error})"
        lines.append(
            f"recipient    : {r.recipient_id:<12} inbox={r.inbox_rows:<5} "
            f"matched={r.matched_receipts:<5} instance={r.instance_id} [{status}]"
        )
    if report.mismatches:
        lines.append(f"MISMATCHES ({len(report.mismatches)}):")
        for m in report.mismatches[:50]:
            lines.append(f"  - {json.dumps(m, ensure_ascii=False)}")
    else:
        lines.append("mismatches   : none")
    if report.unfinished:
        lines.append(f"unfinished   : {len(report.unfinished)} (showing up to 100)")
        for u in report.unfinished[:20]:
            lines.append(f"  - {json.dumps(u, ensure_ascii=False)}")
    lines.append(
        f"verdict      : {'OK' if report.ok else 'INTEGRITY PROBLEMS'}; "
        f"all_delivered={report.all_delivered}"
    )
    lines.append("=" * 72)
    return "\n".join(lines)
