#!/usr/bin/env python3
"""Continuous shipping-order load client for the ship-notification scenario.

Each client represents one shipping station (EAST or WEST) and continuously
commits shipping transactions.  Every transaction inserts one shipping order
(``ship_shipment``) **and** registers the station notification through
:func:`shipnotify.register_notification`, so the notification and the order
commit atomically.

The client targets a steady rate (default ~5 transactions/s) and records:

* a JSONL manifest of every committed notification (one line per tx) for
  cross-checking against the outbox / recipient ledgers;
* a JSON summary with error counts and transaction latency percentiles.

It stops gracefully on SIGTERM/SIGINT (finishes the current transaction).

This script is designed to run in its own container (see deploy/docker-compose.yml)
but runs identically on a host against the three local PostgreSQL instances.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import statistics
import sys
import time
from pathlib import Path
from typing import Any

# Allow running directly from a checkout without installing the package.
for _candidate in (Path(__file__).resolve().parents[1], Path("/app"), Path("/workspace")):
    if (_candidate / "shipnotify" / "__init__.py").is_file():
        if str(_candidate) not in sys.path:
            sys.path.insert(0, str(_candidate))
        break

import psycopg  # noqa: E402

from shipnotify import register_notification  # noqa: E402
from shipnotify.schema import ensure_shipment_schema  # noqa: E402

logger = logging.getLogger("load_client")


class ControlledRollback(Exception):
    """Internal marker for an intentionally rolled-back transaction."""


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round((pct / 100.0) * (len(ordered) - 1))))
    return ordered[idx]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Continuous shipping + notification load client")
    p.add_argument("--station", required=True, choices=["EAST", "WEST"],
                   help="shipping station this client writes for")
    p.add_argument(
        "--dsn",
        default=os.environ.get("SHIP_DSN", "postgresql://postgres@127.0.0.1:55431/shipdb"),
        help="shipping database DSN (env SHIP_DSN)",
    )
    p.add_argument("--client-id", default=None)
    p.add_argument("--rate", type=float, default=5.0, help="target committed tx/s")
    p.add_argument("--duration", type=float, default=0.0,
                   help="run for N seconds; 0 = until SIGTERM/SIGINT")
    p.add_argument("--start-no", type=int, default=1,
                   help="first station-local notice/shipment number")
    p.add_argument("--rollback-rate", type=float, default=0.0,
                   help="fraction of transactions to roll back deliberately (0..1)")
    p.add_argument("--manifest", default=None,
                   help="JSONL file for committed notifications")
    p.add_argument("--summary", default=None, help="JSON summary output path")
    p.add_argument("--max-latency-warn", type=float, default=5.0,
                   help="warn if a transaction exceeds this many seconds")
    p.add_argument("-v", "--verbose", action="store_true")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    client_id = args.client_id or f"shipper-{args.station.lower()}"
    stop_event = {"stop": False}

    def _signal(signum: int, _frame: Any) -> None:
        logger.info("client %s received signal %s, draining", client_id, signum)
        stop_event["stop"] = True

    signal.signal(signal.SIGTERM, _signal)
    signal.signal(signal.SIGINT, _signal)

    manifest_path = Path(args.manifest) if args.manifest else (
        Path(os.environ.get("RUNTIME_DIR", "/workspace/runtime"))
        / "manifests" / f"{args.station.lower()}.jsonl"
    )
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path = Path(args.summary) if args.summary else (
        manifest_path.parent / f"{args.station.lower()}.summary.json"
    )

    latencies_ms: list[float] = []
    errors: list[dict[str, Any]] = []
    counts = {"committed": 0, "rolled_back": 0, "errors": 0, "slow": 0}

    logger.info(
        "client %s starting: station=%s rate=%.2f tps duration=%s rollback=%.2f manifest=%s",
        client_id, args.station, args.rate,
        f"{args.duration:g}s" if args.duration else "until signal",
        args.rollback_rate, manifest_path,
    )

    conn = psycopg.connect(
        args.dsn, connect_timeout=10, application_name=f"load-client-{client_id}"
    )
    ensure_shipment_schema(conn)
    conn.commit()

    interval = 1.0 / max(args.rate, 0.01)
    start_mono = time.perf_counter()
    next_tick = start_mono
    seq = args.start_no
    manifest_fh = manifest_path.open("a", encoding="utf-8")

    try:
        while not stop_event["stop"]:
            if args.duration and (time.perf_counter() - start_mono) >= args.duration:
                break

            # Pace to the target rate with drift correction.
            now = time.perf_counter()
            sleep_for = next_tick - now
            if sleep_for > 0:
                time.sleep(sleep_for)
            next_tick += interval
            # If we fell far behind (e.g. GC pause), reschedule rather than burst.
            if time.perf_counter() > next_tick + interval:
                next_tick = time.perf_counter()

            notice_no = seq
            shipment_no = f"{args.station}-WB-{seq:08d}"
            content = (
                f"[{args.station}] 发货通知 {seq}：运单 {shipment_no} 已出库发运，"
                f"请及时安排派送与签收。（客户端 {client_id}）"
            )
            do_rollback = args.rollback_rate > 0 and (
                (seq * 2654435761) % 1000 / 1000.0 < args.rollback_rate
            )

            t0 = time.perf_counter()
            try:
                # One shipping transaction: 发货单 + 发货通知登记 原子生效。
                conn.execute(
                    "INSERT INTO ship_shipment (station, shipment_no, payload) "
                    "VALUES (%s, %s, %s)",
                    (args.station, shipment_no, json.dumps(
                        {"client": client_id, "seq": seq}, ensure_ascii=False)),
                )
                reg = register_notification(conn, args.station, notice_no, content)

                if do_rollback:
                    # Deliberate rollback: neither the order nor the notification
                    # survives; the notice number must remain reusable later.
                    conn.rollback()
                    counts["rolled_back"] += 1
                    logger.debug("rolled back tx for %s/%s", args.station, notice_no)
                else:
                    conn.commit()
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    latencies_ms.append(elapsed_ms)
                    if elapsed_ms / 1000.0 > args.max_latency_warn:
                        counts["slow"] += 1
                        logger.warning(
                            "slow transaction %s/%s took %.1f ms (limit %.0f ms)",
                            args.station, notice_no, elapsed_ms, args.max_latency_warn * 1000,
                        )
                    manifest_fh.write(json.dumps({
                        "client": client_id,
                        "station": args.station,
                        "notice_no": str(notice_no),
                        "shipment_no": shipment_no,
                        "content": content,
                        "registered_new": reg.created,
                        "committed_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                        "tx_latency_ms": round(elapsed_ms, 3),
                    }, ensure_ascii=False) + "\n")
                    manifest_fh.flush()
                    counts["committed"] += 1
                    if counts["committed"] % 100 == 0:
                        logger.info(
                            "client %s progress: committed=%s rolled_back=%s errors=%s",
                            client_id, counts["committed"], counts["rolled_back"], counts["errors"],
                        )
            except Exception as exc:  # noqa: BLE001 - count and keep the client alive
                try:
                    conn.rollback()
                except Exception:
                    pass
                counts["errors"] += 1
                errors.append({
                    "seq": seq,
                    "station": args.station,
                    "error_type": type(exc).__name__,
                    "error": str(exc)[:1000],
                    "at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                })
                logger.exception("client %s transaction failed at seq=%s", client_id, seq)
                # Reconnect if the connection is unusable.
                if getattr(conn, "closed", False) or type(exc).__name__ in (
                    "OperationalError", "InterfaceError"
                ):
                    try:
                        conn.close()
                    except Exception:
                        pass
                    time.sleep(0.2)
                    conn = psycopg.connect(
                        args.dsn, connect_timeout=10,
                        application_name=f"load-client-{client_id}",
                    )
                    ensure_shipment_schema(conn)
                    conn.commit()

            seq += 1
    finally:
        manifest_fh.close()
        try:
            conn.close()
        except Exception:
            pass

    duration = time.perf_counter() - start_mono
    summary = {
        "client_id": client_id,
        "station": args.station,
        "dsn": args.dsn,
        "target_rate_tps": args.rate,
        "duration_seconds": round(duration, 3),
        "counts": counts,
        "actual_commit_tps": round(counts["committed"] / duration, 3) if duration else 0,
        "latency_ms": {
            "count": len(latencies_ms),
            "p50": round(percentile(latencies_ms, 50), 3),
            "p95": round(percentile(latencies_ms, 95), 3),
            "p99": round(percentile(latencies_ms, 99), 3),
            "max": round(max(latencies_ms), 3) if latencies_ms else 0.0,
            "mean": round(statistics.fmean(latencies_ms), 3) if latencies_ms else 0.0,
        },
        "errors_sample": errors[-20:],
        "error_count": len(errors),
        "manifest": str(manifest_path),
        "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
    }
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info("client %s finished: %s", client_id, json.dumps(
        {k: summary[k] for k in ("counts", "actual_commit_tps", "latency_ms", "error_count")},
        ensure_ascii=False))
    # Legitimate requests must have zero unexpected failures.
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
