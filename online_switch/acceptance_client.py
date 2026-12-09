#!/usr/bin/env python3
"""Online target-switch acceptance client for synchronous Psycopg pools.

The script runs two complementary workloads against two independent PostgreSQL
instances:

1. ``fence``: a deterministic cut-over while one request owns the only pool
   connection and a second request is already waiting for it.
2. ``load``: multiple concurrent read-only workers continuously issue queries;
   the pool target is switched while the load is running.

Every request is appended as one JSONL record containing its result and the
identity of the PostgreSQL instance that served it.  The process exits non-zero
if any safety invariant is violated.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
import psycopg_pool

from identity import identify_connection, identity_key

OLD_LABEL = "pg-old"
NEW_LABEL = "pg-new"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class JsonlRecorder:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._path = path
        self._lock = threading.Lock()
        self._fh = path.open("a", encoding="utf-8")

    def record(self, item: dict[str, Any]) -> None:
        line = json.dumps(item, ensure_ascii=False, sort_keys=True, default=str)
        with self._lock:
            self._fh.write(line + "\n")
            self._fh.flush()

    def close(self) -> None:
        with self._lock:
            self._fh.close()


class CheckBook:
    def __init__(self) -> None:
        self.checks: list[dict[str, Any]] = []
        self._lock = threading.Lock()

    def check(self, name: str, condition: bool, detail: Any = None) -> bool:
        item = {
            "name": name,
            "ok": bool(condition),
            "detail": detail,
            "at": utc_now(),
        }
        with self._lock:
            self.checks.append(item)
        if not condition:
            print(f"FAIL: {name}: {detail}", flush=True)
        else:
            print(f"PASS: {name}", flush=True)
        return bool(condition)

    def all_ok(self) -> bool:
        return all(item["ok"] for item in self.checks)

    def write(self, path: Path) -> None:
        path.write_text(
            json.dumps({"generated_at": utc_now(), "checks": self.checks}, indent=2,
                       ensure_ascii=False),
            encoding="utf-8",
        )


def wait_for_queue(pool: psycopg_pool.ConnectionPool[Any], expected: int,
                   timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with pool._lock:
            waiting = len(pool._waiting)
            pool_size = len(pool._pool)
        if waiting >= expected:
            return
        time.sleep(0.01)
    raise AssertionError(
        f"timed out waiting for {expected} queued clients "
        f"(waiting={waiting}, pool_size={pool_size})"
    )


def wait_for_active_sleep(monitor: psycopg.Connection[Any], backend_pid: int,
                          timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        row = monitor.execute(
            """
            SELECT state, query
            FROM pg_stat_activity
            WHERE pid = %s
            """,
            (backend_pid,),
        ).fetchone()
        if row is not None and row[0] == "active" and "pg_sleep" in (row[1] or ""):
            return
        time.sleep(0.01)
    raise AssertionError("occupant pg_sleep query did not become active")


def run_fence(
    old_dsn: str,
    new_dsn: str,
    output_dir: Path,
    recorder: JsonlRecorder,
    checks: CheckBook,
    hold_seconds: float,
    request_timeout: float,
) -> dict[str, Any]:
    """Deterministically cover occupied connection + waiting client at switch."""
    print("\n=== deterministic occupied/waiting fence ===", flush=True)
    run_id = uuid.uuid4().hex[:12]
    fence_records: list[dict[str, Any]] = []
    record_lock = threading.Lock()

    def add_record(record: dict[str, Any]) -> None:
        record["scenario"] = "fence"
        record["run_id"] = run_id
        with record_lock:
            fence_records.append(record)
        recorder.record(record)

    pool = psycopg_pool.ConnectionPool(
        old_dsn,
        min_size=1,
        max_size=1,
        open=True,
        timeout=request_timeout,
        num_workers=2,
        name="target-switch-fence",
    )
    monitor = psycopg.connect(old_dsn, connect_timeout=5, application_name="fence-monitor")
    occupant_ready = threading.Event()
    occupant_query_active = threading.Event()
    occupant_done = threading.Event()
    state: dict[str, Any] = {}

    def occupant() -> None:
        started_m = time.monotonic()
        record: dict[str, Any] = {
            "request_id": f"{run_id}-occupant",
            "role": "occupant",
            "thread": threading.current_thread().name,
            "started_at": utc_now(),
            "started_monotonic": started_m,
            "ok": False,
            "error": None,
            "identity": None,
        }
        conn: psycopg.Connection[Any] | None = None
        try:
            conn = pool.getconn(timeout=request_timeout)
            identity = identify_connection(conn)
            record["identity"] = identity
            state["occupant_identity"] = identity
            occupant_ready.set()
            # Keep the sole pool connection occupied by an actual query while
            # the cut-over is performed.
            conn.execute(f"SELECT pg_sleep({float(hold_seconds):.3f})")
            occupant_query_active.set()
            record["ok"] = True
        except BaseException as exc:  # noqa: BLE001 - recorded as a test result
            record["error"] = f"{type(exc).__name__}: {exc}"
            occupant_ready.set()
        finally:
            record["finished_at"] = utc_now()
            record["finished_monotonic"] = time.monotonic()
            record["duration_ms"] = round(
                1000.0 * (record["finished_monotonic"] - started_m), 3
            )
            add_record(record)
            if conn is not None:
                try:
                    pool.putconn(conn)
                except Exception as exc:  # noqa: BLE001
                    record["putconn_error"] = f"{type(exc).__name__}: {exc}"
            occupant_done.set()

    def waiting_client(role: str, request_id: str, after_confirmation: bool) -> None:
        started_m = time.monotonic()
        record: dict[str, Any] = {
            "request_id": request_id,
            "role": role,
            "thread": threading.current_thread().name,
            "started_at": utc_now(),
            "started_monotonic": started_m,
            "after_switch_confirmation": after_confirmation,
            "ok": False,
            "error": None,
            "identity": None,
        }
        try:
            with pool.connection(timeout=request_timeout) as conn:
                record["identity"] = identify_connection(conn)
            record["ok"] = True
        except BaseException as exc:  # noqa: BLE001 - recorded as a test result
            record["error"] = f"{type(exc).__name__}: {exc}"
        finally:
            record["finished_at"] = utc_now()
            record["finished_monotonic"] = time.monotonic()
            record["duration_ms"] = round(
                1000.0 * (record["finished_monotonic"] - started_m), 3
            )
            add_record(record)

    occupant_thread = threading.Thread(target=occupant, name="fence-occupant")
    waiter_thread = threading.Thread(
        target=waiting_client,
        args=("waiting", f"{run_id}-waiter", False),
        name="fence-waiter",
    )
    post_thread: threading.Thread | None = None

    switch_info: dict[str, Any] = {}
    try:
        pool.wait(timeout=10)
        occupant_thread.start()
        if not occupant_ready.wait(timeout=10):
            raise AssertionError("occupant did not acquire the pool connection")

        occupant_pid = state["occupant_identity"]["backend_pid"]
        wait_for_active_sleep(monitor, int(occupant_pid))

        waiter_thread.start()
        wait_for_queue(pool, expected=1, timeout=5)

        with pool._lock:
            before = {
                "pool_size": len(pool._pool),
                "waiting": len(pool._waiting),
                "nconns": pool._nconns,
                "max_size": pool.max_size,
                "target_generation": pool.target_generation,
            }
        checks.check(
            "fence: exactly one idle connection absent and one waiter queued",
            before["pool_size"] == 0 and before["waiting"] == 1,
            before,
        )

        # Start a request after the cut-over call returns but before the old
        # occupant releases its connection; it must queue behind the original
        # waiter and ultimately use the new instance.
        switch_started_m = time.monotonic()
        switch_result = pool.switch_target(new_dsn)
        switch_confirmed_m = time.monotonic()
        switch_info = {
            "started_at": utc_now(),
            "confirmed_at": utc_now(),
            "started_monotonic": switch_started_m,
            "confirmed_monotonic": switch_confirmed_m,
            "result": switch_result.as_dict(),
            "old_dsn": old_dsn,
            "new_dsn": new_dsn,
            "before_state": before,
        }
        checks.check(
            "fence: switch result reports generation advance and one waiter",
            switch_result.generation == 1
            and switch_result.waiting_clients == 1
            and switch_result.evicted_connections == 0,
            switch_info,
        )

        post_thread = threading.Thread(
            target=waiting_client,
            args=("post-switch", f"{run_id}-post", True),
            name="fence-post-switch",
        )
        post_thread.start()

        occupant_thread.join(timeout=15)
        waiter_thread.join(timeout=15)
        post_thread.join(timeout=15)

        if occupant_thread.is_alive() or waiter_thread.is_alive() or (
            post_thread is not None and post_thread.is_alive()
        ):
            raise AssertionError("one or more fence threads did not finish")

        by_role = {record["role"]: record for record in fence_records}
        occupant_record = by_role.get("occupant")
        waiter_record = by_role.get("waiting")
        post_record = by_role.get("post-switch")

        checks.check("fence: occupant request succeeded", bool(occupant_record and occupant_record["ok"]),
                     occupant_record)
        checks.check(
            "fence: occupant completed on OLD instance",
            bool(occupant_record and occupant_record["identity"]
                 and occupant_record["identity"]["instance_label"] == OLD_LABEL),
            occupant_record and occupant_record.get("identity"),
        )
        checks.check("fence: waiting request had zero failure",
                     bool(waiter_record and waiter_record["ok"]), waiter_record)
        checks.check(
            "fence: pre-existing waiter is served by NEW after stale-old discard",
            bool(waiter_record and waiter_record["identity"]
                 and waiter_record["identity"]["instance_label"] == NEW_LABEL),
            waiter_record and waiter_record.get("identity"),
        )
        checks.check("fence: post-confirmation request succeeded",
                     bool(post_record and post_record["ok"]), post_record)
        checks.check(
            "fence: post-confirmation request started after confirmation and uses NEW",
            bool(
                post_record
                and post_record["ok"]
                and post_record["started_monotonic"] >= switch_confirmed_m
                and post_record["identity"] is not None
                and post_record["identity"]["instance_label"] == NEW_LABEL
            ),
            {
                "post": post_record,
                "switch_confirmed_monotonic": switch_confirmed_m,
            },
        )

        # A few direct probes after all fence threads have drained.
        probe_identities = []
        for i in range(3):
            with pool.connection(timeout=request_timeout) as conn:
                probe_identities.append(identify_connection(conn))
        checks.check(
            "fence: all later probes use NEW",
            all(item["instance_label"] == NEW_LABEL for item in probe_identities),
            probe_identities,
        )
    finally:
        monitor.close()
        pool.close(timeout=10)

    fence_result = {
        "run_id": run_id,
        "switch": switch_info,
        "records": fence_records,
        "probe_identities": probe_identities if "probe_identities" in locals() else [],
    }
    (output_dir / "fence-result.json").write_text(
        json.dumps(fence_result, indent=2, ensure_ascii=False, default=str),
        encoding="utf-8",
    )
    return fence_result


def run_continuous_load(
    old_dsn: str,
    new_dsn: str,
    output_dir: Path,
    recorder: JsonlRecorder,
    checks: CheckBook,
    threads: int,
    pre_switch_seconds: float,
    post_switch_seconds: float,
    request_timeout: float,
    request_interval: float = 0.005,
) -> dict[str, Any]:
    print("\n=== continuous concurrent read-only load ===", flush=True)
    run_id = uuid.uuid4().hex[:12]
    records: list[dict[str, Any]] = []
    records_lock = threading.Lock()
    stop_event = threading.Event()
    counter_lock = threading.Lock()
    request_counter = 0

    pool = psycopg_pool.ConnectionPool(
        old_dsn,
        min_size=2,
        max_size=8,
        open=True,
        timeout=request_timeout,
        num_workers=3,
        name="target-switch-load",
    )

    def next_request_id(worker_id: int) -> str:
        nonlocal request_counter
        with counter_lock:
            request_counter += 1
            seq = request_counter
        return f"{run_id}-w{worker_id}-{seq:06d}"

    def worker(worker_id: int) -> None:
        while not stop_event.is_set():
            request_id = next_request_id(worker_id)
            started_m = time.monotonic()
            record: dict[str, Any] = {
                "scenario": "load",
                "run_id": run_id,
                "request_id": request_id,
                "worker_id": worker_id,
                "thread": f"load-worker-{worker_id}",
                "started_at": utc_now(),
                "started_monotonic": started_m,
                "ok": False,
                "error_type": None,
                "error": None,
                "identity": None,
            }
            try:
                with pool.connection(timeout=request_timeout) as conn:
                    record["identity"] = identify_connection(conn)
                record["ok"] = True
            except BaseException as exc:  # noqa: BLE001 - must be counted
                record["error_type"] = type(exc).__name__
                record["error"] = f"{type(exc).__name__}: {exc}"
            finally:
                finished_m = time.monotonic()
                record["finished_at"] = utc_now()
                record["finished_monotonic"] = finished_m
                record["duration_ms"] = round(1000.0 * (finished_m - started_m), 3)
                with records_lock:
                    records.append(record)
                recorder.record(record)
            # A small delay keeps the workload steady rather than a tight spin.
            if request_interval > 0:
                time.sleep(request_interval)

    worker_threads = [
        threading.Thread(target=worker, args=(i,), name=f"load-worker-{i}", daemon=True)
        for i in range(threads)
    ]

    switch_info: dict[str, Any] = {}
    try:
        pool.wait(timeout=10)
        for thread in worker_threads:
            thread.start()

        time.sleep(pre_switch_seconds)
        old_seen_before = sum(
            1 for record in records
            if record["identity"] and record["identity"]["instance_label"] == OLD_LABEL
        )
        checks.check(
            "load: sustained OLD traffic before switch",
            old_seen_before >= max(10, threads * 2),
            {"old_requests": old_seen_before, "total_records": len(records)},
        )

        switch_started_m = time.monotonic()
        switch_result = pool.switch_target(new_dsn)
        confirmed_m = time.monotonic()
        switch_info = {
            "started_at": utc_now(),
            "confirmed_at": utc_now(),
            "started_monotonic": switch_started_m,
            "confirmed_monotonic": confirmed_m,
            "result": switch_result.as_dict(),
            "old_dsn": old_dsn,
            "new_dsn": new_dsn,
            "records_before_switch_call": len(records),
        }
        (output_dir / "switch-confirmation.json").write_text(
            json.dumps(switch_info, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        checks.check(
            "load: switch call succeeds and advances generation",
            switch_result.generation == 1,
            switch_info["result"],
        )

        time.sleep(post_switch_seconds)
        stop_event.set()
        for thread in worker_threads:
            thread.join(timeout=20)
        if any(thread.is_alive() for thread in worker_threads):
            raise AssertionError("load worker did not stop")

        # Explicit post-drain probes remove any ambiguity about request start.
        post_probes = []
        for i in range(10):
            with pool.connection(timeout=request_timeout) as conn:
                post_probes.append(identify_connection(conn))
    finally:
        stop_event.set()
        for thread in worker_threads:
            thread.join(timeout=5)
        pool.close(timeout=10)

    errors = [record for record in records if not record["ok"]]
    post_confirmed = [
        record for record in records
        if record["started_monotonic"] >= switch_info["confirmed_monotonic"]
    ]
    post_old = [
        record for record in post_confirmed
        if record["identity"] is not None
        and record["identity"]["instance_label"] == OLD_LABEL
    ]
    counts: dict[str, int] = {}
    system_ids: dict[str, set[str]] = {}
    latencies = [float(record["duration_ms"]) for record in records if record["ok"]]
    for record in records:
        identity = record.get("identity")
        if identity:
            key = identity_key(identity)
            counts[key] = counts.get(key, 0) + 1
            system_ids.setdefault(identity["instance_label"], set()).add(
                identity["system_identifier"]
            )

    latency_summary = {
        "count": len(latencies),
        "min_ms": round(min(latencies), 3) if latencies else None,
        "median_ms": round(statistics.median(latencies), 3) if latencies else None,
        "p95_ms": round(sorted(latencies)[int(0.95 * (len(latencies) - 1))], 3)
        if latencies else None,
        "max_ms": round(max(latencies), 3) if latencies else None,
    }

    checks.check("load: zero unexpected request failures", len(errors) == 0,
                 {"error_count": len(errors), "errors": errors[:10]})
    checks.check(
        "load: requests started after confirmation all use NEW",
        len(post_confirmed) > 0 and len(post_old) == 0,
        {
            "post_confirmation_requests": len(post_confirmed),
            "old_after_confirmation": len(post_old),
            "post_old_records": post_old[:5],
        },
    )
    checks.check(
        "load: post-drain probes all use NEW",
        all(item["instance_label"] == NEW_LABEL for item in post_probes),
        post_probes,
    )
    checks.check(
        "load: both instances actually served traffic (cut-over was observable)",
        any(label == OLD_LABEL for label in system_ids)
        and any(label == NEW_LABEL for label in system_ids),
        {"counts": counts, "system_ids": {k: sorted(v) for k, v in system_ids.items()}},
    )
    checks.check((
        "load: latency stays below the generous 5000 ms acceptance threshold"
    ), latency_summary["max_ms"] is not None and latency_summary["max_ms"] < 5000.0,
        latency_summary,
    )

    summary = {
        "run_id": run_id,
        "generated_at": utc_now(),
        "parameters": {
            "threads": threads,
            "pre_switch_seconds": pre_switch_seconds,
            "post_switch_seconds": post_switch_seconds,
            "request_timeout": request_timeout,
        },
        "switch": switch_info,
        "total_requests": len(records),
        "successful_requests": len(records) - len(errors),
        "failed_requests": len(errors),
        "instance_counts": counts,
        "system_identifiers": {k: sorted(v) for k, v in system_ids.items()},
        "latency_ms": latency_summary,
        "post_confirmation_requests": len(post_confirmed),
        "post_confirmation_old": len(post_old),
        "post_probes": post_probes,
        "errors": errors,
    }
    (output_dir / "load-summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False, default=str), encoding="utf-8"
    )
    return summary


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old-dsn", default=os.getenv(
        "OLD_DSN", "postgresql://postgres@127.0.0.1:55442/postgres"))
    parser.add_argument("--new-dsn", default=os.getenv(
        "NEW_DSN", "postgresql://postgres@127.0.0.1:55443/postgres"))
    parser.add_argument("--output-dir", default=os.getenv(
        "OUTPUT_DIR", "/workspace/online_switch/evidence/manual"))
    parser.add_argument("--threads", type=int, default=int(os.getenv("LOAD_THREADS", "6")))
    parser.add_argument("--pre-switch", type=float, default=float(os.getenv("PRE_SWITCH", "4")))
    parser.add_argument("--post-switch", type=float, default=float(os.getenv("POST_SWITCH", "8")))
    parser.add_argument("--fence-hold", type=float, default=float(os.getenv("FENCE_HOLD", "0.6")))
    parser.add_argument("--request-timeout", type=float, default=float(os.getenv("REQUEST_TIMEOUT", "15")))
    parser.add_argument(
        "--request-interval",
        type=float,
        default=float(os.getenv("REQUEST_INTERVAL", "0.005")),
        help="Delay between requests in each load worker (seconds).",
    )
    parser.add_argument("--mode", choices=["all", "fence", "load"], default="all")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    recorder = JsonlRecorder(output_dir / "requests.jsonl")
    checks = CheckBook()
    overall: dict[str, Any] = {
        "started_at": utc_now(),
        "old_dsn": args.old_dsn,
        "new_dsn": args.new_dsn,
        "mode": args.mode,
    }
    try:
        # Fail fast if the supplied databases are not reachable / identified.
        with psycopg.connect(args.old_dsn, connect_timeout=5) as conn:
            overall["old_identity"] = identify_connection(conn)
        with psycopg.connect(args.new_dsn, connect_timeout=5) as conn:
            overall["new_identity"] = identify_connection(conn)
        print(f"old target: {overall['old_identity']}", flush=True)
        print(f"new target: {overall['new_identity']}", flush=True)
        checks.check("startup: OLD_DSN identifies pg-old",
                     overall["old_identity"]["instance_label"] == OLD_LABEL,
                     overall["old_identity"])
        checks.check("startup: NEW_DSN identifies pg-new",
                     overall["new_identity"]["instance_label"] == NEW_LABEL,
                     overall["new_identity"])
        checks.check("startup: instances have distinct system identifiers",
                     overall["old_identity"]["system_identifier"]
                     != overall["new_identity"]["system_identifier"],
                     {
                         "old": overall["old_identity"]["system_identifier"],
                         "new": overall["new_identity"]["system_identifier"],
                     })

        if args.mode in {"all", "fence"}:
            overall["fence"] = run_fence(
                args.old_dsn, args.new_dsn, output_dir, recorder, checks,
                args.fence_hold, args.request_timeout,
            )
        if args.mode in {"all", "load"}:
            overall["load"] = run_continuous_load(
                args.old_dsn, args.new_dsn, output_dir, recorder, checks,
                args.threads, args.pre_switch, args.post_switch,
                args.request_timeout, args.request_interval,
            )
    except Exception as exc:  # noqa: BLE001 - top-level evidence/exit code
        checks.check("acceptance: runner completed without fatal exception", False,
                     f"{type(exc).__name__}: {exc}")
        raise
    finally:
        recorder.close()
        checks.write(output_dir / "checks.json")
        overall["finished_at"] = utc_now()
        overall["all_checks_passed"] = checks.all_ok()
        (output_dir / "acceptance-result.json").write_text(
            json.dumps(overall, indent=2, ensure_ascii=False, default=str),
            encoding="utf-8",
        )

    if not checks.all_ok():
        print("\nACCEPTANCE FAILED", flush=True)
        return 1
    print("\nACCEPTANCE PASSED", flush=True)
    print(f"evidence written to {output_dir}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
