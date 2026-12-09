"""Exception types for the ship-notification delivery component."""

from __future__ import annotations


class ShipNotifyError(Exception):
    """Base class for all errors raised by :mod:`shipnotify`."""


class NotificationConflictError(ShipNotifyError):
    """The same ``(station, notice_no)`` was registered with different text.

    The unique key identifies one logical notification.  Re-registering the
    same key with identical content is an idempotent re-send and succeeds;
    changing the content for an existing key is an explicit conflict.
    """

    def __init__(
        self,
        station: str,
        notice_no: str,
        *,
        existing_hash: str | None = None,
        supplied_hash: str | None = None,
        existing_content: str | None = None,
    ) -> None:
        self.station = station
        self.notice_no = notice_no
        self.existing_hash = existing_hash
        self.supplied_hash = supplied_hash
        self.existing_content = existing_content
        super().__init__(
            f"notification conflict for station={station!r} notice_no={notice_no!r}: "
            "a notification with the same station and notice number already exists "
            "with different content; re-register with the identical text for a "
            "re-send, or use a new notice number"
        )


class ReceiptConflictError(ShipNotifyError):
    """A recipient database already holds the key with different content.

    This indicates a data-integrity problem (the shipping side prevents the
    conflicting registration); the first accepted row is never overwritten.
    """

    def __init__(self, station: str, notice_no: str, detail: str = "") -> None:
        self.station = station
        self.notice_no = notice_no
        super().__init__(
            f"recipient receipt conflict for station={station!r} "
            f"notice_no={notice_no!r}: {detail}"
        )


class RouteConfigurationError(ShipNotifyError):
    """A station route or recipient endpoint is missing/invalid."""


class SwitchConfirmationError(ShipNotifyError):
    """The old recipient database cannot yet be confirmed for decommission."""
