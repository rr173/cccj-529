"""Synchronous transactional notification delivery built on Psycopg 3.

The package implements the *transactional outbox* pattern for shipping
notifications:

* :func:`register_notification` writes a notification row into the shipping
  database **inside the caller's own PostgreSQL transaction**.  The caller
  keeps full control of commit/rollback, together with the shipping order.
* :class:`~shipnotify.worker.DeliveryWorker` is a synchronous background
  deliverer that forwards committed rows to the station's current recipient
  PostgreSQL database.  Delivery is at-least-once; the recipient side is
  idempotent, so every logical notification has exactly one receipt.
* Routing of stations to recipient databases (including an online cut-over
  of a station from an old recipient database to a new one) lives in the
  shipping database and is picked up by the worker without restart.
* :func:`get_delivery_status` / :func:`get_receipt` query delivery state and
  the immutable first-acceptance receipt by ``(station, notice_no)``.

All public APIs are synchronous and use :mod:`psycopg` (Psycopg 3).
"""

from .errors import (
    NotificationConflictError,
    ReceiptConflictError,
    RouteConfigurationError,
    ShipNotifyError,
    SwitchConfirmationError,
)
from .model import DeliveryStatus, Receipt, Registration, Route, SwitchConfirmation
from .outbox import (
    get_delivery_status,
    get_receipt,
    register_notification,
)
from .routing import (
    configure_recipient,
    configure_route,
    list_routes,
    perform_online_switch,
    get_route,
)
from .reconcile import ReconcileReport, reconcile, render_report
from .schema import (
    ensure_recipient_schema,
    ensure_shipping_schema,
)
from .worker import DeliveryWorker, accept_notification

__version__ = "1.0.0"

__all__ = [
    "__version__",
    # registration / query
    "register_notification",
    "get_delivery_status",
    "get_receipt",
    "Registration",
    "DeliveryStatus",
    "Receipt",
    # schema
    "ensure_shipping_schema",
    "ensure_recipient_schema",
    # routing / online switch
    "configure_recipient",
    "configure_route",
    "get_route",
    "list_routes",
    "Route",
    "SwitchConfirmation",
    "perform_online_switch",
    # delivery worker
    "DeliveryWorker",
    "accept_notification",
    # reconciliation
    "reconcile",
    "ReconcileReport",
    "render_report",
    # errors
    "ShipNotifyError",
    "NotificationConflictError",
    "ReceiptConflictError",
    "RouteConfigurationError",
    "SwitchConfirmationError",
]
