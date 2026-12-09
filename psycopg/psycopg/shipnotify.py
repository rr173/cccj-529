"""Compatibility entry point for the synchronous ship-notification component.

The implementation is the standalone, Psycopg-only package ``shipnotify`` that
ships at the workspace root (``<workspace>/shipnotify``) and is deployed with
``PYTHONPATH`` pointing at the directory that contains it.

This module re-exports that package under the ``psycopg.shipnotify`` namespace
so the same component can be imported from the Psycopg source tree as::

    from psycopg.shipnotify import register_notification, DeliveryWorker

It only bootstraps ``sys.path``; it does not vendor or duplicate code.
"""

from __future__ import annotations

import sys
from pathlib import Path

_CANDIDATE_ROOTS = [
    Path(__file__).resolve().parents[2],  # <workspace> in the source checkout
    Path("/workspace"),
    Path("/app"),
    Path.cwd(),
]

for _root in _CANDIDATE_ROOTS:
    try:
        if (_root / "shipnotify" / "__init__.py").is_file():
            _root_str = str(_root)
            if _root_str not in sys.path:
                sys.path.insert(0, _root_str)
            break
    except OSError:  # pragma: no cover - defensive
        continue

from shipnotify import (  # noqa: E402
    DeliveryStatus,
    DeliveryWorker,
    NotificationConflictError,
    Receipt,
    ReceiptConflictError,
    Registration,
    ReconcileReport,
    Route,
    RouteConfigurationError,
    ShipNotifyError,
    SwitchConfirmation,
    SwitchConfirmationError,
    accept_notification,
    configure_recipient,
    configure_route,
    ensure_recipient_schema,
    ensure_shipping_schema,
    get_delivery_status,
    get_receipt,
    list_routes,
    perform_online_switch,
    reconcile,
    register_notification,
    render_report,
)

__all__ = [
    "DeliveryStatus",
    "DeliveryWorker",
    "NotificationConflictError",
    "Receipt",
    "ReceiptConflictError",
    "Registration",
    "ReconcileReport",
    "Route",
    "RouteConfigurationError",
    "ShipNotifyError",
    "SwitchConfirmation",
    "SwitchConfirmationError",
    "accept_notification",
    "configure_recipient",
    "configure_route",
    "ensure_recipient_schema",
    "ensure_shipping_schema",
    "get_delivery_status",
    "get_receipt",
    "list_routes",
    "perform_online_switch",
    "reconcile",
    "register_notification",
    "render_report",
]
