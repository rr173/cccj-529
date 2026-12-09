"""Immutable data objects exchanged by the component."""

from __future__ import annotations

import dataclasses
import datetime as _dt
from typing import Any

# Delivery state machine of a row in the shipping outbox.
STATUS_QUEUED = "queued"          # committed, waiting to be claimed
STATUS_IN_FLIGHT = "in_flight"    # claimed by a worker / delivery attempted
STATUS_DELIVERED = "delivered"    # recipient accepted and receipt recorded
STATUS_FAILED = "failed"          # terminal, non-retryable conflict

TERMINAL_STATUSES = (STATUS_DELIVERED, STATUS_FAILED)
ACTIVE_STATUSES = (STATUS_QUEUED, STATUS_IN_FLIGHT)


def _to_datetime(value: Any) -> _dt.datetime | None:
    if value is None or isinstance(value, _dt.datetime):
        return value
    if isinstance(value, str):
        try:
            return _dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    return None


@dataclasses.dataclass(frozen=True)
class Registration:
    """The result of :func:`shipnotify.register_notification`.

    ``created`` is ``True`` when a new outbox row was inserted by this call and
    ``False`` when an identical registration already existed (idempotent
    re-send).
    """

    id: int
    station: str
    notice_no: str
    content: str
    content_hash: str
    status: str
    attempts: int
    created_at: _dt.datetime
    created: bool

    def as_dict(self) -> dict[str, Any]:
        d = dataclasses.asdict(self)
        d["created_at"] = self.created_at.isoformat() if self.created_at else None
        return d


@dataclasses.dataclass(frozen=True)
class Receipt:
    """The logical receipt of the *first* acceptance by a recipient database.

    Redelivery (after a crash, a timeout or an explicit re-send) always returns
    the same ``receipt_id`` / ``accepted_at`` / ``recipient_id``: the recipient
    unique key ``(station, notice_no)`` makes acceptance idempotent and the
    first row is never updated.
    """

    station: str
    notice_no: str
    content: str
    content_hash: str
    recipient_id: str
    receipt_id: str
    accepted_at: _dt.datetime
    instance_id: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "station": self.station,
            "notice_no": self.notice_no,
            "content": self.content,
            "content_hash": self.content_hash,
            "recipient_id": self.recipient_id,
            "instance_id": self.instance_id,
            "receipt_id": str(self.receipt_id),
            "accepted_at": self.accepted_at.isoformat() if self.accepted_at else None,
        }


@dataclasses.dataclass(frozen=True)
class DeliveryStatus:
    """Full delivery state of one ``(station, notice_no)`` in the shipping DB."""

    id: int
    station: str
    notice_no: str
    content: str
    content_hash: str
    status: str
    attempts: int
    created_at: _dt.datetime | None
    updated_at: _dt.datetime | None
    claimed_by: str | None
    claimed_at: _dt.datetime | None
    lease_until: _dt.datetime | None
    last_error: str | None
    target_recipient_id: str | None
    delivered_at: _dt.datetime | None
    receipt: Receipt | None

    @property
    def is_delivered(self) -> bool:
        return self.status == STATUS_DELIVERED and self.receipt is not None

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "station": self.station,
            "notice_no": self.notice_no,
            "content": self.content,
            "content_hash": self.content_hash,
            "status": self.status,
            "attempts": self.attempts,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
            "claimed_by": self.claimed_by,
            "claimed_at": self.claimed_at.isoformat() if self.claimed_at else None,
            "lease_until": self.lease_until.isoformat() if self.lease_until else None,
            "last_error": self.last_error,
            "target_recipient_id": self.target_recipient_id,
            "delivered_at": self.delivered_at.isoformat() if self.delivered_at else None,
            "receipt": self.receipt.as_dict() if self.receipt else None,
        }


@dataclasses.dataclass(frozen=True)
class Recipient:
    """A registered recipient PostgreSQL instance/database."""

    recipient_id: str
    dsn: str
    label: str = ""
    instance_id: str | None = None
    retired_at: _dt.datetime | None = None


@dataclasses.dataclass(frozen=True)
class Route:
    """Current routing of one station to a recipient."""

    station: str
    recipient_id: str
    dsn: str
    label: str = ""
    updated_at: _dt.datetime | None = None
    updated_by: str | None = None


@dataclasses.dataclass(frozen=True)
class SwitchConfirmation:
    """Evidence that a station's old recipient may be decommissioned."""

    station: str
    old_recipient_id: str
    new_recipient_id: str
    switched_at: _dt.datetime
    drained_old_pinned: int
    old_receipts_verified: int
    old_inbox_rows: int
    new_recipient_instance_id: str | None
    old_recipient_instance_id: str | None
    mismatches: list[dict[str, Any]]
    switch_log_id: int | None
    old_decommissionable: bool

    def as_dict(self) -> dict[str, Any]:
        return {
            "station": self.station,
            "old_recipient_id": self.old_recipient_id,
            "new_recipient_id": self.new_recipient_id,
            "switched_at": self.switched_at.isoformat() if self.switched_at else None,
            "drained_old_pinned": self.drained_old_pinned,
            "old_receipts_verified": self.old_receipts_verified,
            "old_inbox_rows": self.old_inbox_rows,
            "old_recipient_instance_id": self.old_recipient_instance_id,
            "new_recipient_instance_id": self.new_recipient_instance_id,
            "mismatches": self.mismatches,
            "switch_log_id": self.switch_log_id,
            "old_decommissionable": self.old_decommissionable,
        }
