"""End-to-end tests for the pipeline recording replayer."""

from __future__ import annotations

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
sys.path.insert(0, os.path.dirname(_HERE))

from pg_replay.model import ERROR, SKIPPED, SUCCESS, UNDETERMINED  # noqa: E402
from pg_replay.recording import load_messages  # noqa: E402
from pg_replay.replay import replay  # noqa: E402
from pg_replay.wire import Message  # noqa: E402

from msgbuild import (  # noqa: E402
    bind,
    bind_complete,
    command_complete,
    data_row,
    describe_portal,
    error_response,
    execute,
    flush,
    no_data,
    notice,
    parse,
    parse_complete,
    ready,
    row_description,
    sync,
)


def session_from_frames(frames: list[tuple[str, bytes]]) -> object:
    messages = []
    for seq, (direction, frame) in enumerate(frames, 1):
        messages.append(Message(seq, direction, frame[0], frame[5:]))
    return replay(messages)


def C(frame: bytes) -> tuple[str, bytes]:
    return ("C", frame)


def S(frame: bytes) -> tuple[str, bytes]:
    return ("S", frame)


def test_happy_path_select_and_insert():
    frames = [
        C(parse("", "SELECT 1 AS a")),
        C(bind()),
        C(describe_portal()),
        C(execute()),
        C(flush()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("a", 23)])),
        S(data_row([b"1"])),
        S(command_complete("SELECT 1")),
        S(ready()),
        C(parse("", "INSERT INTO t VALUES ($1)")),
        C(bind(params=[b"9"])),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(no_data()),
        S(command_complete("INSERT 0 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)

    assert len(session.groups) == 2
    q1, q2 = session.queries
    assert (q1.group_id, q1.position) == (1, 1)
    assert q1.status == SUCCESS
    assert q1.command_tag == "SELECT 1"
    assert q1.rows_received == 1
    assert q1.n_columns == 1
    assert q1.effective_sql == "SELECT 1 AS a"

    assert q2.status == SUCCESS
    assert q2.command_tag == "INSERT 0 1"
    assert q2.rows_received == 0
    assert q2.n_columns == 0
    assert not session.control_failures


def test_named_statement_reused_without_parse():
    frames = [
        C(parse("s1", "UPDATE t SET v = $1 WHERE id = $2")),
        C(bind(portal="p1", stmt="s1", params=[b"7", b"3"])),
        C(execute(portal="p1")),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(no_data()),
        S(command_complete("UPDATE 1")),
        S(ready()),
        # Next group: no Parse, rebind the existing named statement.
        C(bind(portal="p2", stmt="s1", params=[b"8", b"4"])),
        C(execute(portal="p2")),
        C(sync()),
        S(bind_complete()),
        S(no_data()),
        S(command_complete("UPDATE 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    q1, q2 = session.queries
    assert q2.requested_sql is None
    assert q2.effective_sql == "UPDATE t SET v = $1 WHERE id = $2"
    assert q2.status == SUCCESS
    assert q2.command_tag == "UPDATE 1"


def test_error_skips_rest_of_group_but_next_group_runs():
    frames = [
        # Group 1: bad parse, then two queries that must be skipped.
        C(parse("", "SELECT FROM")),
        C(bind()),
        C(execute()),
        C(flush()),
        C(parse("", "INSERT INTO t VALUES (1)")),
        C(bind()),
        C(execute()),
        C(flush()),
        C(parse("", "DELETE FROM t")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(error_response("42601", "syntax error")),
        S(ready()),
        # Group 2 was already pipelined before the answers arrived.
        C(parse("", "SELECT 2")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("?column?", 23)])),
        S(data_row([b"2"])),
        S(command_complete("SELECT 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    g1 = session.groups[0].queries
    assert [q.status for q in g1] == [ERROR, SKIPPED, SKIPPED]
    assert g1[0].sqlstate == "42601"
    assert g1[1].skipped_due_to_seq == g1[0].error_seq
    assert g1[2].effective_sql is None
    q4 = session.queries[3]
    assert q4.group_id == 2
    assert q4.status == SUCCESS
    assert q4.rows_received == 1


def test_skipped_unnamed_parse_keeps_old_unnamed_statement():
    frames = [
        # Group 1: establish an unnamed statement successfully.
        C(parse("", "SELECT 100")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("a", 23)])),
        S(data_row([b"100"])),
        S(command_complete("SELECT 1")),
        S(ready()),
        # Group 2: a failing query whose unnamed Parse is skipped during
        # error recovery, so it must NOT replace the existing slot.
        C(parse("", "SELECT BROKEN")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(error_response("42601", "broken syntax")),
        S(ready()),
        # Group 3 (request may already be pipelined before group 2's answer):
        # a Bind with no Parse reuses group 1's still-existing unnamed stmt.
        C(bind()),
        C(execute()),
        C(sync()),
        S(bind_complete()),
        S(row_description([("a", 23)])),
        S(data_row([b"100"])),
        S(command_complete("SELECT 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    assert len(session.groups) == 3
    q_broken = session.groups[1].queries[0]
    q_reuse = session.groups[2].queries[0]
    assert q_broken.status == ERROR
    assert q_broken.sqlstate == "42601"
    assert q_reuse.status == SUCCESS
    assert q_reuse.requested_sql is None
    assert q_reuse.effective_sql == "SELECT 100"


def test_error_on_sync_attributed_to_group():
    frames = [
        # Empty group: only a Sync, which itself errors (e.g. ROLLBACK issue).
        C(sync()),
        S(error_response("25P02", "current transaction is aborted")),
        S(ready()),
        # Follow-up group still works.
        C(parse("", "SELECT 1")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("a", 23)])),
        S(data_row([b"1"])),
        S(command_complete("SELECT 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    group1 = session.groups[0]
    assert group1.group_error_seq is not None
    assert group1.group_sqlstate == "25P02"
    assert session.queries[0].status == SUCCESS


def test_corrupt_datarow_truncated_other_queries_still_delivered():
    # Hand-craft a DataRow whose column length overruns the message.
    bad = bytes([ord("D")]) + (13).to_bytes(4, "big")
    bad += (1).to_bytes(2, "big")  # one column
    bad += (8).to_bytes(4, "big", signed=True)  # claims 8 bytes
    bad += b"abc"  # only 3 present
    frames = [
        C(parse("", "SELECT * FROM broken")),
        C(bind()),
        C(execute()),
        C(flush()),
        C(parse("", "INSERT INTO ok VALUES (1)")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("a", 25)])),
        S(bad),
        S(command_complete("SELECT 1")),
        S(parse_complete()),
        S(bind_complete()),
        S(no_data()),
        S(command_complete("INSERT 0 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    q1, q2 = session.queries
    assert q1.is_corrupt
    assert "overruns" in q1.corruptions[0].reason or "remain" in q1.corruptions[0].reason
    assert q1.corruptions[0].message_seq == 12
    # Even with a completion message present, the recorded result is corrupt.
    assert q1.command_tag == "SELECT 1"
    assert q2.status == SUCCESS
    assert not q2.is_corrupt


def test_corrupt_datarow_column_count_mismatch():
    frames = [
        C(parse("", "SELECT a, b FROM t")),
        C(bind()),
        C(describe_portal()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("a", 23), ("b", 25)])),
        S(data_row([b"1"])),  # one column instead of two
        S(command_complete("SELECT 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    q = session.queries[0]
    assert q.is_corrupt
    assert any("column(s)" in c.reason and "2" in c.reason for c in q.corruptions)
    assert q.rows_received == 1
    assert q.status == SUCCESS  # completion observed; corruption flagged separately


def test_corrupt_datarow_truncated_header():
    bad = bytes([ord("D")]) + (6).to_bytes(4, "big") + (2).to_bytes(2, "big")
    bad += (5).to_bytes(4, "big") + b"ab"  # value header claims 5, 2 bytes left
    frames = [
        C(parse("", "SELECT 1")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("a", 23)])),
        S(bad),
        S(command_complete("SELECT 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    q = session.queries[0]
    assert q.is_corrupt
    assert q.corruptions[0].message_seq == 8


def test_recording_ends_midway_marks_undetermined():
    frames = [
        C(parse("", "SELECT 1")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        # No RowDescription/DataRow/CommandComplete/Z: evidence runs out.
    ]
    session = session_from_frames(frames)
    q = session.queries[0]
    assert q.status == UNDETERMINED
    assert not q.is_corrupt


def test_notices_are_ignored_for_attribution():
    frames = [
        C(parse("", "DELETE FROM t")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(notice("plan hint")),
        S(parse_complete()),
        S(notice()),
        S(bind_complete()),
        S(no_data()),
        S(command_complete("DELETE 5")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    q = session.queries[0]
    assert q.status == SUCCESS
    assert q.command_tag == "DELETE 5"
    assert q.rows_received == 0


def test_pipelined_requests_before_any_response():
    # All three groups are sent before the first byte comes back.
    frames = [
        C(parse("", "INSERT INTO t VALUES (1)")),
        C(bind()),
        C(execute()),
        C(sync()),
        C(parse("", "UPDATE t SET v = 2")),
        C(bind()),
        C(execute()),
        C(sync()),
        C(parse("", "SELECT 1")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(no_data()),
        S(command_complete("INSERT 0 1")),
        S(ready()),
        S(parse_complete()),
        S(bind_complete()),
        S(no_data()),
        S(command_complete("UPDATE 1")),
        S(ready()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("a", 23)])),
        S(data_row([b"1"])),
        S(command_complete("SELECT 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    assert [q.group_id for q in session.queries] == [1, 2, 3]
    assert all(q.status == SUCCESS for q in session.queries)
    assert [q.position for q in session.queries] == [1, 1, 1]


def test_jsonl_loader_roundtrip(tmp_path=None):
    import json
    import tempfile

    frames = [
        C(parse("", "SELECT 1")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("a", 23)])),
        S(data_row([b"1"])),
        S(command_complete("SELECT 1")),
        S(ready()),
    ]
    lines = []
    for direction, frame in frames:
        lines.append(json.dumps({"direction": "client" if direction == "C" else "server",
                                 "message": frame.hex()}))
    with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as fh:
        fh.write("\n".join(lines))
        path = fh.name
    with open(path, encoding="utf-8") as fh:
        messages = load_messages(fh.read())
    session = replay(messages)
    assert session.queries[0].status == SUCCESS
    assert messages[0].type_char == "P"


def test_bad_declared_length_rejected():
    import json
    import tempfile

    good = parse("", "SELECT 1")
    tampered = good[:1] + (len(good) - 1 + 7).to_bytes(4, "big") + good[5:]
    with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as fh:
        fh.write(json.dumps({"direction": "client", "message": tampered.hex()}))
        path = fh.name
    with open(path, encoding="utf-8") as fh:
        try:
            load_messages(fh.read())
        except Exception as exc:  # noqa: BLE001
            assert "declared message length" in str(exc)
        else:
            raise AssertionError("expected RecordingError")


def test_malformed_client_message_reports_undetermined_range():
    # Bind with an empty payload is structurally invalid.
    bad_bind = bytes([ord("B")]) + (4).to_bytes(4, "big")
    frames = [
        C(parse("", "SELECT 1")),
        C(bad_bind),
        C(execute()),
        C(sync()),
    ]
    session = session_from_frames(frames)
    assert session.control_failures
    cf = session.control_failures[0]
    assert cf.message_seq == 2
    # The first query was fully requested before the corruption point.
    assert session.queries[0].status == UNDETERMINED


def test_corrupt_query_in_group_followed_by_healthy_sibling():
    # Two successful queries in one Sync group; the first has a corrupt row,
    # the second must still be delivered in full.
    bad = (
        bytes([ord("D")]) + (11).to_bytes(4, "big")
        + (1).to_bytes(2, "big")
        + (6).to_bytes(4, "big", signed=True) + b"abc"
    )
    frames = [
        C(parse("", "SELECT 1")),
        C(bind()),
        C(execute()),
        C(flush()),
        C(parse("", "INSERT INTO ok VALUES (1)")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("a", 23)])),
        S(bad),
        S(command_complete("SELECT 1")),
        S(parse_complete()),
        S(bind_complete()),
        S(no_data()),
        S(command_complete("INSERT 0 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    q1, q2 = session.queries
    assert q1.group_id == q2.group_id == 1
    assert q1.is_corrupt and q1.status == SUCCESS
    assert not q2.is_corrupt
    assert q2.status == SUCCESS
    assert q2.command_tag == "INSERT 0 1"
    assert q2.rows_received == 0


def test_utf8_sql_template_preserved():
    sql = "SELECT '你好，世界' AS greeting"
    frames = [
        C(parse("s", sql)),
        C(bind(stmt="s")),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("greeting", 25)])),
        S(data_row(["你好，世界".encode("utf-8")])),
        S(command_complete("SELECT 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    q = session.queries[0]
    assert q.status == SUCCESS
    assert q.effective_sql == sql
    assert q.rows_received == 1


def test_base64_loader():
    import base64
    import json
    import tempfile

    frames = [
        C(parse("", "DELETE FROM t WHERE id = $1")),
        C(bind(params=[b"42"])),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(no_data()),
        S(command_complete("DELETE 1")),
        S(ready()),
    ]
    lines = []
    for direction, frame in frames:
        lines.append(
            json.dumps(
                {
                    "dir": "client" if direction == "C" else "server",
                    "data": base64.b64encode(frame).decode("ascii"),
                }
            )
        )
    with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as fh:
        fh.write("\n".join(lines))
        path = fh.name
    with open(path, encoding="utf-8") as fh:
        messages = load_messages(fh.read())
    session = replay(messages)
    assert len(messages) == len(frames)
    assert session.queries[0].command_tag == "DELETE 1"


def test_named_portals_and_many_queries_per_group():
    frames = [
        C(parse("a", "SELECT 1")),
        C(bind(portal="pa", stmt="a")),
        C(execute(portal="pa")),
        C(flush()),
        C(parse("b", "UPDATE t SET v = 1")),
        C(bind(portal="pb", stmt="b")),
        C(describe_portal("pb")),
        C(execute(portal="pb")),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("a", 23)])),
        S(data_row([b"1"])),
        S(command_complete("SELECT 1")),
        S(parse_complete()),
        S(bind_complete()),
        S(no_data()),
        S(command_complete("UPDATE 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    g = session.groups[0]
    assert [q.position for q in g.queries] == [1, 2]
    assert [q.portal_name for q in g.queries] == ["pa", "pb"]
    assert [q.status for q in g.queries] == [SUCCESS, SUCCESS]
    assert g.queries[1].has_describe


def test_flush_between_groups_does_not_change_attribution():
    frames = [
        C(parse("", "INSERT INTO t VALUES (1)")),
        C(bind()),
        C(execute()),
        C(flush()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(no_data()),
        S(command_complete("INSERT 0 1")),
        S(ready()),
        C(flush()),  # Flush with no pending query is harmless.
        C(parse("", "DELETE FROM t")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(no_data()),
        S(command_complete("DELETE 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    assert len(session.groups) == 2
    assert [q.status for q in session.queries] == [SUCCESS, SUCCESS]
    assert not session.control_failures


def test_multiple_data_rows_counted():
    frames = [
        C(parse("", "SELECT v FROM t")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("v", 23)])),
        S(data_row([b"1"])),
        S(data_row([b"2"])),
        S(data_row([None])),
        S(command_complete("SELECT 3")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    q = session.queries[0]
    assert q.rows_received == 3
    assert q.command_tag == "SELECT 3"


def test_error_mid_group_then_next_pipelined_group_complete():
    # Three groups all sent up front; group 2 fails, groups 1 and 3 succeed.
    frames = [
        C(parse("", "SELECT 1")),
        C(bind()),
        C(execute()),
        C(sync()),
        C(parse("", "SELECT BAD SYNTAX")),
        C(bind()),
        C(execute()),
        C(sync()),
        C(parse("", "SELECT 3")),
        C(bind()),
        C(execute()),
        C(sync()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("a", 23)])),
        S(data_row([b"1"])),
        S(command_complete("SELECT 1")),
        S(ready()),
        S(error_response("42601", "syntax error")),
        S(ready()),
        S(parse_complete()),
        S(bind_complete()),
        S(row_description([("a", 23)])),
        S(data_row([b"3"])),
        S(command_complete("SELECT 1")),
        S(ready()),
    ]
    session = session_from_frames(frames)
    by_group = {g.group_id: g.queries for g in session.groups}
    assert by_group[1][0].status == SUCCESS
    assert by_group[2][0].status == ERROR
    assert by_group[2][0].sqlstate == "42601"
    assert by_group[3][0].status == SUCCESS
    assert by_group[3][0].rows_received == 1


def main() -> None:
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    failures = 0
    for test in tests:
        try:
            test()
        except Exception as exc:  # noqa: BLE001
            failures += 1
            print(f"FAIL {test.__name__}: {type(exc).__name__}: {exc}")
        else:
            print(f"PASS {test.__name__}")
    print(f"\n{len(tests) - failures}/{len(tests)} passed")
    raise SystemExit(1 if failures else 0)


if __name__ == "__main__":
    main()
