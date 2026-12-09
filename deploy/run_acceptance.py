#!/usr/bin/env python3
"""End-to-end acceptance driver for the ship-notification delivery component.

Runs the complete scenario described by the task against three PostgreSQL
instances (locally launched clusters or the docker-compose topology):

  1. schema + topology setup (EAST -> old recipient, WEST -> new recipient);
  2. crash recovery: a worker dies right after the old recipient commits;
     restart must return the SAME first receipt and create no duplicate;
  3. idempotent re-register / content conflict / rollback number reuse /
     shared notice numbers across stations;
  4. two continuous load clients at ~5 tx/s each while EAST is switched
     online from the old DB to the new DB;
  5. drain + old-recipient confirmation;
  6. full cross-database reconciliation and API receipt queries;
  7. optional old-DB decommission/restore hooks with post-stop checks.

The driver spawns the worker and the two load clients as separate OS
processes (mirroring the independent containers in the target topology).

Examples (local clusters on high ports):

    PYTHONPATH=/workspace python3 /workspace/deploy/run_acceptance.py \\
        --runtime-dir /home/node/lab/runtime

Against docker-compose service names:

    python deploy/run_acceptance.py \\
        --ship-dsn postgresql://postgres@pg-ship:5432/shipdb \\
        --old-dsn  postgresql://postgres@pg-recv-old:5432/recvdb \\
        --new-dsn  postgresql://postgres@pg-recv-new:5432/recvdb
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

# --- make the shipnotify package importable when invoked by path -----------
_PKG_ROOT = Path(__file__).resolve().parents[1]  # /workspace
if (_PKG_ROOT / "shipnotify" / "__init__.py").is_file() and str(_PKG_ROOT) not in sys.path:
    sys.path.insert(0, str(_PKG_ROOT))

import psycopg  # noqa: E402

from shipnotify import (  # noqa: E402
    NotificationConflictError,
    get_delivery_status,
    get_receipt,
    perform_online_switch,
    reconcile,
    register_notification,
    ensure_shipping_schema,
    ensure_recipient_schema,
    configure_recipient,
    configure_route,
)
from shipnotify.schema import ensure_shipment_schema  # noqa: E402
from shipnotify.outbox import sha256_text  # noqa: E402

DEFAULT_SHIP_DSN = "postgresql://postgres@127.0.0.1:55431/shipdb"
DEFAULT_OLD_DSN = "postgresql://postgres@127.0.0.1:55432/recvdb"
DEFAULT_NEW_DSN = "postgresql://postgres@127.0.0.1:55433/recvdb"
OLD_ID = "EAST-OLD"
NEW_ID = "RECV-NEW"


class Acceptance:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.failures: list[str] = []
        self.checks = 0
        run_stamp = time.strftime("%Y%m%d-%H%M%S")
        self.run_dir = Path(args.runtime_dir) / f"accept-{run_stamp}"
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.worker_logs: list[Path] = []
        self.client_procs: list[subprocess.Popen] = []
        self.worker_proc: subprocess.Popen | None = None
        self.metrics: dict[str, Any] = {"run_dir": str(self.run_dir)}

    # ------------------------------------------------------------- helpers
    def check(self, condition: bool, message: str) -> None:
        self.checks += 1
        if condition:
            print(f"  PASS  {message}")
        else:
            self.failures.append(message)
            print(f"  FAIL  {message}")

    def log(self, msg: str) -> None:
        print(f"\n=== {msg} ===", flush=True)

    def connect(self, dsn: str) -> psycopg.Connection:
        return psycopg.connect(dsn, connect_timeout=10, application_name="acceptance")

    def env(self) -> dict[str, str]:
        env = os.environ.copy()
        existing = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = str(_PKG_ROOT) + (os.pathsep + existing if existing else "")
        env["PYTHONUNBUFFERED"] = "1"
        return env

    def write_json(self, name: str, payload: Any) -> Path:
        path = self.run_dir / name
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str),
                        encoding="utf-8")
        return path

    def register_committed(self, dsn: str, station: str, no: int | str, text: str):
        conn = self.connect(dsn)
        try:
            reg = register_notification(conn, station, no, text)
            conn.commit()
            return reg
        finally:
            conn.close()

    def wait_status(
        self, dsn: str, station: str, no: int | str,
        *, want: str = "delivered", timeout: float = 40.0,
    ):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            conn = self.connect(dsn)
            try:
                st = get_delivery_status(conn, station, no)
                last = st
                if st is not None and st.status == want:
                    return st
                if want == "delivered" and st is not None and st.status == "failed":
                    return st
            finally:
                conn.close()
            time.sleep(0.1)
        return last

    def inbox_row(self, dsn: str, station: str, no: str) -> tuple[Any, ...] | None:
        conn = self.connect(dsn)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT receipt_id, station, notice_no, content, content_hash, "
                    "recipient_id, accepted_at FROM ship_notification_inbox "
                    "WHERE station=%s AND notice_no=%s",
                    (station, str(no)),
                )
                return cur.fetchone()
        finally:
            conn.close()

    def inbox_count(self, dsn: str, station: str, no: str) -> int:
        conn = self.connect(dsn)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT count(*) FROM ship_notification_inbox WHERE station=%s AND notice_no=%s",
                    (station, str(no)),
                )
                return int(cur.fetchone()[0])
        finally:
            conn.close()

    # ------------------------------------------------------------- phases
    def reset_and_topology(self) -> None:
        self.log("Phase 0: reset databases and configure topology")
        ship = self.connect(self.args.ship_dsn)
        old = self.connect(self.args.old_dsn)
        new = self.connect(self.args.new_dsn)
        try:
            ensure_shipping_schema(ship)
            ensure_shipment_schema(ship)
            ensure_recipient_schema(old)
            ensure_recipient_schema(new)
            with ship.cursor() as cur:
                cur.execute(
                    "TRUNCATE ship_notify_outbox, ship_notify_switch_log, "
                    "ship_notify_route, ship_notify_recipient, ship_shipment "
                    "RESTART IDENTITY CASCADE"
                )
            ship.commit()
            for c in (old, new):
                with c.cursor() as cur:
                    cur.execute("TRUNCATE ship_notification_inbox RESTART IDENTITY")
                c.commit()
            configure_recipient(ship, OLD_ID, self.args.old_dsn, label="East old DB")
            configure_recipient(ship, NEW_ID, self.args.new_dsn, label="New DB (East+West)")
            configure_route(ship, "EAST", OLD_ID, updated_by="acceptance")
            configure_route(ship, "WEST", NEW_ID, updated_by="acceptance")
            ship.commit()
        finally:
            ship.close()
            old.close()
            new.close()
        self.check(True, "schemas ensured, tables reset, routes EAST->EAST-OLD / WEST->RECV-NEW")

    def start_worker(self, *, fault: str | None, worker_id: str, lease: float = 2.0):
        log_path = self.run_dir / f"worker-{worker_id}.log"
        self.worker_logs.append(log_path)
        cmd = [
            sys.executable, "-m", "shipnotify.cli", "worker",
            "--shipping-dsn", self.args.ship_dsn,
            "--worker-id", worker_id,
            "--lease", str(lease),
            "--poll", "0.05",
            "--refresh", "0.2",
        ]
        if fault:
            cmd += ["--fault", fault]
        fh = log_path.open("wb")
        proc = subprocess.Popen(
            cmd, stdout=fh, stderr=subprocess.STDOUT, env=self.env(), cwd=str(_PKG_ROOT)
        )
        proc._log_fh = fh  # type: ignore[attr-defined]
        print(f"  started worker {worker_id} pid={proc.pid} log={log_path}", flush=True)
        return proc

    def stop_worker(self, proc: subprocess.Popen | None, timeout: float = 15.0) -> None:
        if proc is None or proc.poll() is not None:
            return
        proc.terminate()
        try:
            proc.wait(timeout=timeout)
            print(f"  worker pid={proc.pid} exited code={proc.returncode}", flush=True)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            print(f"  worker pid={proc.pid} killed after SIGTERM timeout", flush=True)
        fh = getattr(proc, "_log_fh", None)
        if fh is not None:
            fh.close()

    def phase_crash_recovery(self) -> dict[str, Any]:
        self.log("Phase 1: crash after recipient commit -> restart keeps first receipt")
        key = "CRASH-0001"
        text = "崩溃恢复测试：收件库已提交、投递进程未收到结果即退出"
        self.register_committed(self.args.ship_dsn, "EAST", key, text)

        fault_worker = self.start_worker(fault="crash_after_recipient_commit",
                                         worker_id="crash-fault")
        try:
            rc = fault_worker.wait(timeout=30)
        except subprocess.TimeoutExpired:
            fault_worker.kill()
            rc = -999
        self.check(rc != 0, f"fault worker exited non-zero after injected crash (rc={rc})")
        fault_fh = getattr(fault_worker, "_log_fh", None)
        if fault_fh is not None:
            fault_fh.close()
        time.sleep(0.5)

        first = self.inbox_row(self.args.old_dsn, "EAST", key)
        self.check(first is not None, "OLD recipient has the committed crash-test row")
        self.check(self.inbox_count(self.args.old_dsn, "EAST", key) == 1,
                   "OLD inbox has exactly one row for the crash key")
        first_receipt = None
        if first is not None:
            first_receipt = {
                "receipt_id": str(first[0]), "station": first[1], "notice_no": first[2],
                "content": first[3], "content_hash": first[4],
                "recipient_id": first[5], "accepted_at": str(first[6]),
            }
            self.check(first[5] == OLD_ID, f"first acceptance label is {OLD_ID} (got {first[5]})")
            self.check(first[4] == sha256_text(text), "first acceptance content hash matches")

        st = get_delivery_status(self.connect(self.args.ship_dsn), "EAST", key)
        self.check(st is not None and st.status == "in_flight" and st.receipt is None,
                   f"shipping row is in_flight without receipt after crash (status={st.status if st else None})")

        # Restart a healthy worker; it recovers the interrupted row and replays
        # against the pinned OLD recipient, where the row already exists.
        self.worker_proc = self.start_worker(fault=None, worker_id="normal")
        st = self.wait_status(self.args.ship_dsn, "EAST", key, timeout=40)
        self.check(st is not None and st.is_delivered,
                   f"crash-test notification redelivered and marked delivered "
                   f"(status={st.status if st else None})")

        if st and st.receipt and first_receipt:
            self.check(st.receipt.receipt_id == first_receipt["receipt_id"],
                       "restart produced the SAME receipt_id (no duplicate receipt)")
            self.check(st.receipt.recipient_id == OLD_ID,
                       f"receipt still attributes first acceptance to {OLD_ID} "
                       f"(got {st.receipt.recipient_id})")
            self.check(st.receipt.content == text, "receipt preserves original content")
            self.check(str(st.receipt.accepted_at) == first_receipt["accepted_at"],
                       "first accepted_at unchanged after recovery")
        self.check(self.inbox_count(self.args.old_dsn, "EAST", key) == 1,
                   "OLD inbox still has exactly one row after recovery")
        self.check(self.inbox_count(self.args.new_dsn, "EAST", key) == 0,
                   "crash key was never written to the NEW recipient")
        self.write_json("crash-recovery.json", {
            "first_recipient_receipt": first_receipt,
            "shipping_receipt": st.receipt.as_dict() if st and st.receipt else None,
        })
        return {"first_receipt": first_receipt}

    def phase_functional(self) -> None:
        self.log("Phase 2: idempotent re-send, conflict, rollback reuse, shared numbers")

        # 2a. identical re-registration -> one row, stable receipt.
        k1 = "FUNC-IDEM-1"
        t1 = "同站同号且内容相同的登记允许重送：幂等测试文本"
        r1 = self.register_committed(self.args.ship_dsn, "EAST", k1, t1)
        r2 = self.register_committed(self.args.ship_dsn, "EAST", k1, t1)
        self.check(r1.created is True and r2.created is False,
                   "first register creates row; identical re-register is idempotent (created=False)")
        st = self.wait_status(self.args.ship_dsn, "EAST", k1, timeout=30)
        self.check(st is not None and st.is_delivered, "idempotent key delivered")
        conn = self.connect(self.args.ship_dsn)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) FROM ship_notify_outbox WHERE station='EAST' AND notice_no=%s", (k1,))
                n_rows = int(cur.fetchone()[0])
        finally:
            conn.close()
        self.check(n_rows == 1, f"exactly one outbox row for idempotent key (got {n_rows})")
        rcpt_a = get_receipt(self.connect(self.args.ship_dsn), "EAST", k1)
        rcpt_b = get_receipt(self.connect(self.args.ship_dsn), "EAST", k1)
        self.check(rcpt_a is not None and rcpt_b is not None and rcpt_a.receipt_id == rcpt_b.receipt_id,
                   "repeated receipt queries return the same logical receipt")
        self.check(self.inbox_count(self.args.old_dsn, "EAST", k1) == 1,
                   "recipient inbox has exactly one row for idempotent key")

        # Direct replay through the recipient API must return the same receipt.
        from shipnotify.worker import accept_notification
        rconn = self.connect(self.args.old_dsn)
        try:
            replay = accept_notification(
                rconn, station="EAST", notice_no=k1, content=t1,
                content_hash=sha256_text(t1), recipient_id=OLD_ID,
            )
            self.check(rcpt_a is not None and replay.receipt_id == rcpt_a.receipt_id,
                       "explicit recipient redelivery returns the first receipt")
        finally:
            rconn.close()

        # 2b. same key, different content -> explicit conflict.
        k2 = "FUNC-CONFLICT-1"
        self.register_committed(self.args.ship_dsn, "EAST", k2, "原始内容 A")
        conflict_raised = False
        conn = self.connect(self.args.ship_dsn)
        try:
            try:
                register_notification(conn, "EAST", k2, "不同内容 B（必须冲突）")
            except NotificationConflictError as exc:
                conflict_raised = True
                self.check("conflict" in str(exc).lower() or "冲突" in str(exc) or "conflict" in str(exc).lower(),
                           f"conflict error is explicit: {type(exc).__name__}")
            # The failed logical registration must not abort the caller's tx.
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                self.check(cur.fetchone()[0] == 1, "caller transaction remains usable after conflict")
            conn.rollback()
        finally:
            conn.close()
        self.check(conflict_raised, "same station+number with different content raises NotificationConflictError")
        st2 = self.wait_status(self.args.ship_dsn, "EAST", k2, timeout=20)
        self.check(st2 is not None and st2.content == "原始内容 A" and st2.is_delivered,
                   "conflicting registration never overwrites the original content/receipt")
        row2 = self.inbox_row(self.args.old_dsn, "EAST", k2)
        self.check(row2 is not None and row2[3] == "原始内容 A", "recipient keeps original content A")

        # 2c. rolled-back registration must vanish and free the number.
        k3 = "REUSE-0001"
        conn = self.connect(self.args.ship_dsn)
        try:
            register_notification(conn, "EAST", k3, "这条登记随发货事务一起回滚")
            conn.rollback()
        finally:
            conn.close()
        st3 = get_delivery_status(self.connect(self.args.ship_dsn), "EAST", k3)
        self.check(st3 is None, "rolled-back registration leaves no outbox row")
        time.sleep(1.0)
        self.check(
            self.inbox_count(self.args.old_dsn, "EAST", k3) == 0,
            "rolled-back notification is never delivered",
        )
        self.register_committed(self.args.ship_dsn, "EAST", k3, "合法重新登记的新内容 REUSE")
        st3b = self.wait_status(self.args.ship_dsn, "EAST", k3, timeout=30)
        self.check(st3b is not None and st3b.is_delivered and st3b.content == "合法重新登记的新内容 REUSE",
                   "notice number reused after rollback with the new content")
        row3 = self.inbox_row(self.args.old_dsn, "EAST", k3)
        self.check(row3 is not None and row3[3] == "合法重新登记的新内容 REUSE",
                   "recipient received the post-rollback registration content")

        # 2d. same notice number on two stations is independent.
        k4 = "SHARED-NO-9"
        self.register_committed(self.args.ship_dsn, "EAST", k4, "东站共用通知号 9 的文本")
        self.register_committed(self.args.ship_dsn, "WEST", k4, "西站共用通知号 9 的文本")
        se = self.wait_status(self.args.ship_dsn, "EAST", k4, timeout=30)
        sw = self.wait_status(self.args.ship_dsn, "WEST", k4, timeout=30)
        self.check(se is not None and se.is_delivered and se.receipt.recipient_id == OLD_ID,
                   "shared number EAST copy delivered to OLD")
        self.check(sw is not None and sw.is_delivered and sw.receipt.recipient_id == NEW_ID,
                   "shared number WEST copy delivered to NEW")
        self.check(se.receipt.receipt_id != sw.receipt.receipt_id,
                   "the two stations' same-number notifications have distinct receipts")

    def start_clients(self) -> tuple[subprocess.Popen, subprocess.Popen]:
        self.log(f"Phase 3: start two load clients at {self.args.rate} tx/s each")
        east_cmd = [
            sys.executable, str(_PKG_ROOT / "deploy" / "load_client.py"),
            "--station", "EAST", "--dsn", self.args.ship_dsn,
            "--rate", str(self.args.rate),
            "--manifest", str(self.run_dir / "east.jsonl"),
            "--summary", str(self.run_dir / "east.summary.json"),
            "--max-latency-warn", "5",
        ]
        west_cmd = [
            sys.executable, str(_PKG_ROOT / "deploy" / "load_client.py"),
            "--station", "WEST", "--dsn", self.args.ship_dsn,
            "--rate", str(self.args.rate),
            "--manifest", str(self.run_dir / "west.jsonl"),
            "--summary", str(self.run_dir / "west.summary.json"),
            "--max-latency-warn", "5",
        ]
        east_log = (self.run_dir / "east-client.log").open("wb")
        west_log = (self.run_dir / "west-client.log").open("wb")
        east = subprocess.Popen(east_cmd, stdout=east_log, stderr=subprocess.STDOUT,
                                env=self.env(), cwd=str(_PKG_ROOT))
        west = subprocess.Popen(
            west_cmd, stdout=west_log, stderr=subprocess.STDOUT,
            env=self.env(), cwd=str(_PKG_ROOT),
        )
        east._log_fh = east_log  # type: ignore[attr-defined]
        west._log_fh = west_log  # type: ignore[attr-defined]
        self.client_procs = [east, west]
        print(f"  east client pid={east.pid}, west client pid={west.pid}", flush=True)
        return east, west

    def terminate_clients(self) -> dict[str, Any]:
        summaries: dict[str, Any] = {}
        for proc, station in zip(self.client_procs, ("east", "west")):
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    rc = proc.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    rc = proc.wait()
                print(f"  {station} client exit code={rc}", flush=True)
                self.check(rc == 0, f"{station} load client exited cleanly (rc={rc})")
            fh = getattr(proc, "_log_fh", None)
            if fh is not None:
                fh.close()
            summary_path = self.run_dir / f"{station}.summary.json"
            if summary_path.exists():
                summaries[station] = json.loads(summary_path.read_text(encoding="utf-8"))
        return summaries

    def phase_load_and_switch(self) -> dict[str, Any]:
        east, west = self.start_clients()
        time.sleep(self.args.pre_switch)
        self.check(east.poll() is None and west.poll() is None,
                   "both load clients still running when switch begins")
        east_lines = sum(1 for _ in open(self.run_dir / "east.jsonl", encoding="utf-8")) if (self.run_dir / "east.jsonl").exists() else 0
        west_lines = sum(1 for _ in open(self.run_dir / "west.jsonl", encoding="utf-8")) if (self.run_dir / "west.jsonl").exists() else 0
        print(f"  committed before switch: east={east_lines} west={west_lines}", flush=True)
        self.check(east_lines >= self.args.rate * self.args.pre_switch * 0.5,
                   f"EAST client produced steady load before switch ({east_lines} commits)")

        self.log("Phase 3a: online switch EAST: EAST-OLD -> RECV-NEW while load continues")
        t0 = time.monotonic()
        confirmation = perform_online_switch(
            self.args.ship_dsn, "EAST", NEW_ID, old_recipient_id=OLD_ID,
            drain_timeout=self.args.switch_drain_timeout, poll_interval=0.1,
        )
        switch_seconds = time.monotonic() - t0
        self.write_json("switch-confirmation.json", confirmation.as_dict())
        self.metrics["switch_seconds"] = round(switch_seconds, 3)
        self.check(confirmation.old_decommissionable,
                   f"switch confirmed OLD decommissionable in {switch_seconds:.2f}s "
                   f"(verified={confirmation.old_receipts_verified}, inbox={confirmation.old_inbox_rows})")
        self.check(east.poll() is None and west.poll() is None,
                   "both clients kept committing throughout the online switch")

        time.sleep(self.args.post_switch)
        self.check(east.poll() is None and west.poll() is None,
                   "both clients still running after post-switch traffic window")
        summaries = self.terminate_clients()

        for station, s in summaries.items():
            lat = s.get("latency_ms", {})
            self.check(s.get("error_count", 0) == 0,
                       f"{station} client had zero unexpected failures "
                       f"(errors={s.get('error_count')})")
            self.check(lat.get("max", 0.0) < 5000.0,
                       f"{station} registration tx max latency {lat.get('max')} ms < 5000 ms "
                       f"(p95={lat.get('p95')}, p99={lat.get('p99')})")
            self.check(lat.get("p95", 0.0) < 5000.0,
                       f"{station} registration tx p95 {lat.get('p95')} ms < 5000 ms")
            tps = s.get("actual_commit_tps", 0)
            print(f"  {station}: target={s.get('target_rate_tps')} actual={tps} tps "
                  f"committed={s['counts']['committed']} latency={lat}", flush=True)
            self.check(tps >= self.args.rate * 0.5,
                       f"{station} sustained ~{self.args.rate} tx/s (actual {tps})")
            self.metrics[f"{station}_summary"] = s
        self.write_json("client-summaries.json", summaries)
        return {"confirmation": confirmation.as_dict(), "summaries": summaries}

    def wait_all_delivered(self, timeout: float = 90.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            conn = self.connect(self.args.ship_dsn)
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT status, count(*) FROM ship_notify_outbox GROUP BY status"
                    )
                    counts = dict(cur.fetchall())
            finally:
                conn.close()
            pending = counts.get("queued", 0) + counts.get("in_flight", 0)
            if pending == 0:
                print(f"  all outbox rows settled: {counts}", flush=True)
                return
            time.sleep(0.25)
        raise AssertionError(f"not all rows delivered within {timeout}s: {counts}")

    def phase_reconcile(self) -> dict[str, Any]:
        self.log("Phase 4: full reconciliation across ship + OLD + NEW")
        self.wait_all_delivered()
        report = reconcile(self.args.ship_dsn)
        from shipnotify.reconcile import render_report
        print(render_report(report))
        self.write_json("reconciliation-before-decommission.json", report.as_dict())
        latest = Path(self.args.runtime_dir) / "reconciliation-report.json"
        report.write_json(latest)
        self.check(report.ok, f"reconciliation found no integrity mismatches "
                              f"({len(report.mismatches)} mismatches)")
        self.check(report.all_delivered, "every outbox row is delivered")
        self.check(report.failed_total == 0, "no terminal-failed rows")

        # Attribution invariants over the client traffic.
        self.log("Phase 4b: attribution of every client notification")
        for station in ("east", "west"):
            manifest = self.run_dir / f"{station}.jsonl"
            if not manifest.exists():
                continue
            keys = [json.loads(line)["notice_no"] for line in manifest.read_text(encoding="utf-8").splitlines() if line.strip()]
            dsn_station = "EAST" if station == "east" else "WEST"
            split = {OLD_ID: 0, NEW_ID: 0, None: 0}
            conn = self.connect(self.args.ship_dsn)
            try:
                for no in keys:
                    st = get_delivery_status(conn, dsn_station, no)
                    if st is None or not st.is_delivered:
                        self.check(False, f"manifest key {dsn_station}/{no} delivered")
                        continue
                    split[st.receipt.recipient_id] = split.get(st.receipt.recipient_id, 0) + 1
                    # content must match the manifest text
                    manifest_text = manifest.read_text(encoding="utf-8").splitlines()
                    manifest_line = next(
                        json.loads(line) for line in manifest_text
                        if json.loads(line)["notice_no"] == str(no)
                    )
                    if st.content != manifest_line["content"]:
                        self.check(False, f"content preserved for {dsn_station}/{no}")
            finally:
                conn.close()
            print(f"  {station} ({dsn_station}) manifest keys={len(keys)} attribution={split}", flush=True)
            self.metrics[f"{station}_attribution"] = split
            if dsn_station == "EAST":
                self.check(split.get(OLD_ID, 0) >= 10,
                           f"pre-switch EAST load landed in OLD ({split.get(OLD_ID, 0)} keys)")
                self.check(split.get(NEW_ID, 0) >= 10,
                           f"post-switch EAST load landed in NEW ({split.get(NEW_ID, 0)} keys)")
            else:
                self.check(split.get(NEW_ID, 0) == len(keys),
                           f"all WEST load landed in NEW ({split.get(NEW_ID, 0)}/{len(keys)})")

        # Historic functional keys must be attributed to OLD / NEW correctly.
        for key, rid in [("CRASH-0001", OLD_ID), ("FUNC-IDEM-1", OLD_ID),
                         ("FUNC-CONFLICT-1", OLD_ID), ("REUSE-0001", OLD_ID),
                         ("SHARED-NO-9", OLD_ID)]:
            st = get_delivery_status(self.connect(self.args.ship_dsn), "EAST", key)
            self.check(st is not None and st.is_delivered and st.receipt.recipient_id == rid,
                       f"EAST historical key {key} first receipt stays at {rid}")
        st_w = get_delivery_status(self.connect(self.args.ship_dsn), "WEST", "SHARED-NO-9")
        self.check(st_w is not None and st_w.is_delivered and st_w.receipt.recipient_id == NEW_ID,
                   "WEST shared key receipt at NEW")

        # Query API spot samples printed for the record.
        samples = []
        sample_keys = [
            ("EAST", "CRASH-0001"),
            ("EAST", "REUSE-0001"),
            ("WEST", "SHARED-NO-9"),
        ]
        for station, no in sample_keys:
            rcpt = get_receipt(self.connect(self.args.ship_dsn), station, no)
            samples.append(rcpt.as_dict() if rcpt else None)
            self.check(rcpt is not None and bool(rcpt.content),
                       f"query API returns receipt with original content for {station}/{no}")
        self.write_json("receipt-samples.json", samples)
        return report.as_dict()

    def phase_decommission_hook(self) -> None:
        if not self.args.decommission_old_cmd:
            print("\n  (no --decommission-old-cmd provided; skipping live old-DB stop phase)")
            return
        self.log("Phase 5: decommission OLD recipient and verify continued service")
        print(f"  running: {self.args.decommission_old_cmd}", flush=True)
        r = subprocess.run(self.args.decommission_old_cmd, shell=True, check=False,
                           capture_output=True, text=True, timeout=120)
        print(r.stdout[-2000:])
        if r.returncode != 0:
            print(r.stderr[-2000:])
        self.check(r.returncode == 0, "decommission-old command succeeded")
        time.sleep(2.0)

        # New traffic after OLD is gone must still flow to NEW for both stations.
        post_keys = []
        for i in range(1, 4):
            k = f"AFTER-STOP-E-{i}"
            self.register_committed(self.args.ship_dsn, "EAST", k, f"旧库停用后东站新通知 {i}")
            post_keys.append(("EAST", k))
        for i in range(1, 4):
            k = f"AFTER-STOP-W-{i}"
            self.register_committed(self.args.ship_dsn, "WEST", k, f"旧库停用后西站新通知 {i}")
            post_keys.append(("WEST", k))
        for station, k in post_keys:
            st = self.wait_status(self.args.ship_dsn, station, k, timeout=40)
            self.check(st is not None and st.is_delivered and st.receipt.recipient_id == NEW_ID,
                       f"post-decommission {station}/{k} delivered to NEW")
            self.check(self.inbox_count(self.args.new_dsn, station, k) == 1,
                       f"NEW inbox has exactly one row for {station}/{k}")
        # Shipping-side receipt history for OLD-era keys stays queryable.
        hist = get_receipt(self.connect(self.args.ship_dsn), "EAST", "CRASH-0001")
        self.check(hist is not None and hist.recipient_id == OLD_ID and hist.receipt_id,
                   "OLD-era receipt remains queryable from shipping DB after OLD stop")

        if self.args.restore_old_cmd:
            print(f"  restoring old via: {self.args.restore_old_cmd}", flush=True)
            r = subprocess.run(self.args.restore_old_cmd, shell=True, check=False,
                               capture_output=True, text=True, timeout=120)
            print(r.stdout[-2000:])
            self.check(r.returncode == 0, "restore-old command succeeded")
            # Wait for old to accept connections again.
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                try:
                    c = self.connect(self.args.old_dsn)
                    c.close()
                    break
                except Exception:
                    time.sleep(0.5)
            else:
                self.check(False, "OLD database did not come back after restore")
            report2 = reconcile(self.args.ship_dsn)
            self.write_json("reconciliation-after-restore.json", report2.as_dict())
            self.check(report2.ok, "full reconciliation OK after OLD restored")

    def run(self) -> int:
        started = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        self.metrics["started_at"] = started
        try:
            self.reset_and_topology()
            self.phase_crash_recovery()
            self.phase_functional()
            self.phase_load_and_switch()
            self.phase_reconcile()
            self.phase_decommission_hook()
        except Exception as exc:
            self.failures.append(f"driver exception: {type(exc).__name__}: {exc}")
            import traceback
            traceback.print_exc()
        finally:
            if self.worker_proc is not None:
                self.stop_worker(self.worker_proc)
            for p in self.client_procs:
                if p.poll() is None:
                    p.kill()

        result = {
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "checks": self.checks,
            "failures": self.failures,
            "passed": not self.failures,
            "metrics": self.metrics,
            "run_dir": str(self.run_dir),
        }
        self.write_json("acceptance-result.json", result)
        print("\n" + "#" * 72)
        print(f"ACCEPTANCE {'PASSED' if not self.failures else 'FAILED'}: "
              f"{self.checks - len(self.failures)}/{self.checks} checks passed")
        for f in self.failures:
            print(f"  - {f}")
        print(f"artifacts: {self.run_dir}")
        print("#" * 72)
        return 0 if not self.failures else 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Shipnotify end-to-end acceptance")
    p.add_argument("--ship-dsn", default=os.environ.get("SHIP_DSN", DEFAULT_SHIP_DSN))
    p.add_argument("--old-dsn", default=os.environ.get("OLD_DSN", DEFAULT_OLD_DSN))
    p.add_argument("--new-dsn", default=os.environ.get("NEW_DSN", DEFAULT_NEW_DSN))
    p.add_argument("--runtime-dir", default=os.environ.get("RUNTIME_DIR", "/workspace/runtime"))
    p.add_argument("--rate", type=float, default=5.0)
    p.add_argument("--pre-switch", type=float, default=8.0)
    p.add_argument("--post-switch", type=float, default=12.0)
    p.add_argument("--switch-drain-timeout", type=float, default=60.0)
    p.add_argument("--decommission-old-cmd", default=None,
                   help="shell command that stops/decommissions the OLD recipient DB")
    p.add_argument("--restore-old-cmd", default=None,
                   help="shell command that restarts the OLD recipient DB")
    return p


if __name__ == "__main__":
    raise SystemExit(Acceptance(build_parser().parse_args()).run())
