"""Command line interface for the ship-notification component.

Examples
--------
Configure the topology (shipping control plane + recipient directory/routes)::

    python -m shipnotify.cli setup-topology \\
        --shipping-dsn 'postgresql://postgres@pg-ship:5432/shipdb' \\
        --recipient EAST-OLD='postgresql://postgres@pg-recv-old:5432/recvdb' \\
        --recipient RECV-NEW='postgresql://postgres@pg-recv-new:5432/recvdb' \\
        --route EAST=EAST-OLD --route WEST=RECV-NEW

Run the background deliverer::

    python -m shipnotify.cli worker --shipping-dsn 'postgresql://.../shipdb'

Online cut-over of East to the new database with old-decommission check::

    python -m shipnotify.cli switch --shipping-dsn ... --station EAST --to RECV-NEW

Query a receipt / reconcile everything::

    python -m shipnotify.cli status --shipping-dsn ... --station EAST --no 123
    python -m shipnotify.cli reconcile --shipping-dsn ... --json-out report.json
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
from typing import Sequence

import psycopg

from . import __version__
from .outbox import get_delivery_status, register_notification
from .reconcile import reconcile, render_report
from .routing import (
    configure_recipient,
    configure_route,
    perform_online_switch,
)
from .schema import ensure_recipient_schema, ensure_shipping_schema
from .worker import DeliveryWorker


def _dsn_default(env_name: str, default: str) -> str:
    import os

    return os.environ.get(env_name, default)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m shipnotify.cli",
        description="Transactional shipping-notification delivery (Psycopg 3, sync).",
    )
    parser.add_argument("--version", action="version", version=f"shipnotify {__version__}")
    parser.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init_ship = sub.add_parser("init-shipping", help="create shipping-side tables")
    p_init_ship.add_argument("--shipping-dsn", default=_dsn_default("SHIP_DSN", ""))

    p_init_recv = sub.add_parser("init-recipient", help="create recipient inbox table")
    p_init_recv.add_argument("--dsn", required=True)

    p_setup = sub.add_parser("setup-topology", help="create schemas, register recipients and routes")
    p_setup.add_argument("--shipping-dsn", default=_dsn_default(
        "SHIP_DSN", "postgresql://postgres@127.0.0.1:55431/shipdb"))
    p_setup.add_argument(
        "--recipient", action="append", default=[], metavar="ID=DSN",
        help="recipient endpoint, repeatable; e.g. EAST-OLD=postgresql://...",
    )
    p_setup.add_argument(
        "--route", action="append", default=[], metavar="STATION=RECIPIENT_ID",
        help="station route, repeatable; e.g. EAST=EAST-OLD",
    )
    p_setup.add_argument("--label", action="append", default=[], metavar="ID=LABEL",
                         help="optional label per recipient, repeatable")

    p_worker = sub.add_parser("worker", help="run the background delivery loop")
    p_worker.add_argument("--shipping-dsn", default=_dsn_default(
        "SHIP_DSN", "postgresql://postgres@127.0.0.1:55431/shipdb"))
    p_worker.add_argument("--poll", type=float, default=0.05)
    p_worker.add_argument("--batch", type=int, default=100)
    p_worker.add_argument("--lease", type=float, default=10.0)
    p_worker.add_argument("--refresh", type=float, default=1.0)
    p_worker.add_argument("--worker-id", default=None)
    p_worker.add_argument("--fault", choices=["crash_after_recipient_commit"], default=None)
    p_worker.add_argument("--no-auto-recover", action="store_true")

    p_reg = sub.add_parser("register", help="register one notification and commit")
    p_reg.add_argument("--shipping-dsn", default=_dsn_default(
        "SHIP_DSN", "postgresql://postgres@127.0.0.1:55431/shipdb"))
    p_reg.add_argument("--station", required=True)
    p_reg.add_argument("--no", dest="notice_no", required=True, help="notice number (int or str)")
    p_reg.add_argument("--text", required=True)
    p_reg.add_argument("--as-int", action="store_true", help="parse --no as integer")

    p_status = sub.add_parser("status", help="query delivery status/receipt")
    p_status.add_argument("--shipping-dsn", default=_dsn_default(
        "SHIP_DSN", "postgresql://postgres@127.0.0.1:55431/shipdb"))
    p_status.add_argument("--station", required=True)
    p_status.add_argument("--no", dest="notice_no", required=True)
    p_status.add_argument("--as-int", action="store_true")

    p_switch = sub.add_parser("switch", help="online station cut-over + old confirmation")
    p_switch.add_argument("--shipping-dsn", default=_dsn_default(
        "SHIP_DSN", "postgresql://postgres@127.0.0.1:55431/shipdb"))
    p_switch.add_argument("--station", required=True)
    p_switch.add_argument("--to", dest="new_recipient", required=True)
    p_switch.add_argument("--old", dest="old_recipient", default=None)
    p_switch.add_argument("--drain-timeout", type=float, default=60.0)

    p_recon = sub.add_parser("reconcile", help="cross-check outbox against recipient inboxes")
    p_recon.add_argument("--shipping-dsn", default=_dsn_default(
        "SHIP_DSN", "postgresql://postgres@127.0.0.1:55431/shipdb"))
    p_recon.add_argument("--json-out", default=None)
    p_recon.add_argument("--expect-ok", action="store_true",
                         help="exit non-zero if reconciliation finds mismatches")

    p_wait = sub.add_parser("wait-drained", help="wait until no queued/in_flight rows remain")
    p_wait.add_argument("--shipping-dsn", default=_dsn_default(
        "SHIP_DSN", "postgresql://postgres@127.0.0.1:55431/shipdb"))
    p_wait.add_argument("--timeout", type=float, default=60.0)
    p_wait.add_argument("--station", default=None)

    return parser


def _parse_kv(items: Sequence[str], *, what: str) -> dict[str, str]:
    result: dict[str, str] = {}
    for item in items:
        if "=" not in item:
            raise SystemExit(f"invalid {what} entry {item!r}: expected ID=VALUE")
        key, value = item.split("=", 1)
        key = key.strip()
        if not key:
            raise SystemExit(f"invalid {what} entry {item!r}: empty id")
        result[key] = value
    return result


def _cmd_init_shipping(args: argparse.Namespace) -> int:
    if not args.shipping_dsn:
        raise SystemExit("--shipping-dsn (or SHIP_DSN) is required")
    with psycopg.connect(args.shipping_dsn) as conn:
        ensure_shipping_schema(conn)
    print("shipping schema ensured")
    return 0


def _cmd_init_recipient(args: argparse.Namespace) -> int:
    with psycopg.connect(args.dsn) as conn:
        ensure_recipient_schema(conn)
    print("recipient schema ensured")
    return 0


def _cmd_setup_topology(args: argparse.Namespace) -> int:
    recipients = _parse_kv(args.recipient, what="--recipient")
    labels = _parse_kv(args.label, what="--label")
    routes = _parse_kv(args.route, what="--route")
    with psycopg.connect(args.shipping_dsn) as conn:
        ensure_shipping_schema(conn)
        for rid, dsn in recipients.items():
            configure_recipient(conn, rid, dsn, label=labels.get(rid, ""))
        for station, rid in routes.items():
            configure_route(conn, station, rid, updated_by="cli-setup")
        conn.commit()

    # Initialize every recipient inbox so the worker can deliver immediately.
    for rid, dsn in recipients.items():
        with psycopg.connect(dsn) as rconn:
            ensure_recipient_schema(rconn)
        print(f"recipient schema ensured: {rid}")

    print(json.dumps({
        "recipients": list(recipients),
        "routes": routes,
    }, ensure_ascii=False, indent=2))
    return 0


def _cmd_worker(args: argparse.Namespace) -> int:
    worker = DeliveryWorker(
        args.shipping_dsn,
        poll_interval=args.poll,
        batch_size=args.batch,
        lease_seconds=args.lease,
        route_refresh_interval=args.refresh,
        worker_id=args.worker_id,
        fault=args.fault,
        auto_recover=not args.no_auto_recover,
    )
    stop = worker.stop_event

    def _handle_signal(signum: int, _frame: object) -> None:
        logging.getLogger("shipnotify.cli").info("received signal %s; stopping", signum)
        worker.request_stop()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    worker.run_forever(stop)
    return 0


def _notice_value(raw: str, as_int: bool) -> int | str:
    if as_int:
        try:
            return int(raw)
        except ValueError as exc:
            raise SystemExit(f"--no {raw!r} is not an integer") from exc
    return raw


def _cmd_register(args: argparse.Namespace) -> int:
    notice = _notice_value(args.notice_no, args.as_int)
    with psycopg.connect(args.shipping_dsn) as conn:
        reg = register_notification(conn, args.station, notice, args.text)
        conn.commit()
    print(json.dumps(reg.as_dict(), ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_status(args: argparse.Namespace) -> int:
    notice = _notice_value(args.notice_no, args.as_int)
    with psycopg.connect(args.shipping_dsn) as conn:
        status = get_delivery_status(conn, args.station, notice)
    if status is None:
        print(json.dumps({"found": False, "station": args.station, "notice_no": str(notice)},
                         ensure_ascii=False, indent=2))
        return 1
    print(json.dumps({"found": True, **status.as_dict()}, ensure_ascii=False, indent=2, default=str))
    return 0


def _cmd_switch(args: argparse.Namespace) -> int:
    confirmation = perform_online_switch(
        args.shipping_dsn,
        args.station,
        args.new_recipient,
        old_recipient_id=args.old_recipient,
        drain_timeout=args.drain_timeout,
    )
    print(json.dumps(confirmation.as_dict(), ensure_ascii=False, indent=2, default=str))
    return 0 if confirmation.old_decommissionable else 2


def _cmd_reconcile(args: argparse.Namespace) -> int:
    report = reconcile(args.shipping_dsn)
    print(render_report(report))
    if args.json_out:
        path = report.write_json(args.json_out)
        print(f"report written to {path}")
    if args.expect_ok and not report.ok:
        return 2
    return 0


def _cmd_wait_drained(args: argparse.Namespace) -> int:
    import time

    deadline = time.monotonic() + args.timeout
    last = -1
    while True:
        with psycopg.connect(args.shipping_dsn) as conn:
            with conn.cursor() as cur:
                if args.station:
                    cur.execute(
                        "SELECT count(*) FROM ship_notify_outbox "
                        "WHERE station=%s AND status IN ('queued','in_flight')",
                        (args.station,),
                    )
                else:
                    cur.execute(
                        "SELECT count(*) FROM ship_notify_outbox "
                        "WHERE status IN ('queued','in_flight')"
                    )
                remaining = int(cur.fetchone()[0])
        if remaining == 0:
            print("all outbox rows delivered (or terminal-failed excluded)")
            return 0
        if remaining != last:
            print(f"waiting: {remaining} unfinished row(s)")
            last = remaining
        if time.monotonic() >= deadline:
            print(f"timeout after {args.timeout}s with {remaining} unfinished", file=sys.stderr)
            return 2
        time.sleep(0.2)


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    handlers = {
        "init-shipping": _cmd_init_shipping,
        "init-recipient": _cmd_init_recipient,
        "setup-topology": _cmd_setup_topology,
        "worker": _cmd_worker,
        "register": _cmd_register,
        "status": _cmd_status,
        "switch": _cmd_switch,
        "reconcile": _cmd_reconcile,
        "wait-drained": _cmd_wait_drained,
    }
    return handlers[args.command](args)


if __name__ == "__main__":
    raise SystemExit(main())
