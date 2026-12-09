"""Reconstruct per-query outcomes from a bidirectional protocol recording.

The recording is replayed in a single observation-order pass, maintaining the
server-side state the protocol exposes:

* named and unnamed prepared statements (Parse slots);
* named and unnamed portals (Bind slots);
* the pipeline error-recovery state in which everything but Sync is skipped.

Client messages build the request structure and open Sync groups; server
messages drive the actual outcomes.  A statement slot is only updated when
the corresponding ParseComplete is observed, so a Parse skipped during error
recovery naturally does not replace the previously created (e.g. unnamed)
statement.
"""

from __future__ import annotations

from . import wire
from .model import (
    ERROR,
    SKIPPED,
    SUCCESS,
    UNDETERMINED,
    ControlFailure,
    Group,
    Query,
    Session,
)
from .wire import Message, WireError

# Stages of one query while decoding the client stream.
_ST_START = 0
_ST_AFTER_PARSE = 1
_ST_AFTER_BIND = 2
_ST_AFTER_DESCRIBE = 3
_ST_AFTER_EXECUTE = 4

# Expected phase of the query whose results are currently being received.
PHASE_BIND = "bind"
PHASE_DESCRIBE = "describe"
PHASE_EXECUTE = "execute"

# Backend messages that are session noise and never belong to a query result.
_IGNORED_BACKEND = {
    wire.BE_NOTICE_RESPONSE,
    wire.BE_NOTIFICATION,
    wire.BE_PARAMETER_STATUS,
}

_COPY_BACKEND = {
    wire.BE_COPY_IN_RESPONSE,
    wire.BE_COPY_OUT_RESPONSE,
    wire.BE_COPY_BOTH_RESPONSE,
}


def replay(messages: list[Message]) -> Session:
    session = Session(messages=len(messages))

    # Client-side request bookkeeping
    group: Group | None = None
    query: Query | None = None
    stage = _ST_START
    qid = 0
    fatal_seq: int | None = None

    # Server-side response bookkeeping
    statements: dict[str, str] = {}  # stmt name -> SQL template
    head = 0  # index into session.queries: next query awaiting a response
    phase: str | None = None
    n_columns: int | None = None
    in_recovery = False  # server skipping everything until Sync/Z
    in_resync = False  # local control confusion: ignore everything until Z
    # Groups whose client Sync was observed but whose ReadyForQuery has not
    # been consumed yet, in observation order.  A later group's Sync can
    # appear before an earlier group's Z, so a scalar "last sync" cannot tell
    # which group a Z closes.
    open_sync_groups: list[Group] = []

    def current_query() -> Query | None:
        return session.queries[head] if head < len(session.queries) else None

    def advance() -> None:
        nonlocal head, phase, n_columns
        head += 1
        phase = None
        n_columns = None

    def advance_past_skipped() -> None:
        """Move the head over the failed query and its SKIPPED group tail.

        After an error the failing query is settled (ERROR) and the remaining
        queries of the group are SKIPPED, so the server produces no further
        messages for any of them; the head must land on the first query of a
        later group that still expects a response.
        """
        nonlocal head
        while head < len(session.queries):
            q = session.queries[head]
            if q.status not in (SKIPPED, ERROR):
                break
            head += 1
        phase = None
        n_columns = None

    def control_fault(msg: Message, reason: str) -> None:
        nonlocal in_resync
        in_resync = True
        affected = [
            q.qid for q in session.queries[head:] if q.status == UNDETERMINED
        ]
        session.warn(msg.seq, f"session control information corrupt: {reason}")
        session.control_failures.append(
            ControlFailure(msg.seq, reason, affected)
        )

    for msg in messages:
        # -------------------------------------------------------------- #
        # Client messages: request structure and Sync groups
        # -------------------------------------------------------------- #
        if msg.direction == "C":
            t = msg.type_byte

            if t == wire.FE_SYNC:
                if group is None:
                    # An empty group containing only this Sync is still a group.
                    group = Group(group_id=len(session.groups) + 1)
                    session.groups.append(group)
                group.sync_msg_seq = msg.seq
                open_sync_groups.append(group)
                group = None
                query = None
                stage = _ST_START
                continue

            if fatal_seq is not None:
                # Client control stream already unusable: keep recognising
                # Syncs above, but build no further queries.
                continue

            try:
                if t == wire.FE_FLUSH:
                    continue  # delivery hint, no ordering semantics here
                if t == wire.FE_TERMINATE:
                    continue  # session end marker

                if group is None:
                    group = Group(group_id=len(session.groups) + 1)
                    session.groups.append(group)

                if t == wire.FE_PARSE:
                    if stage not in (_ST_START, _ST_AFTER_EXECUTE):
                        raise WireError(
                            msg.seq,
                            "Parse starts a new query before the previous one "
                            "completed",
                        )
                    req = wire.parse_parse(msg.payload, msg.seq)
                    qid += 1
                    query = Query(
                        qid=qid,
                        group_id=group.group_id,
                        position=len(group.queries) + 1,
                    )
                    group.queries.append(query)
                    session.queries.append(query)
                    query.has_parse = True
                    query.requested_sql = req.query
                    query.stmt_name = req.stmt_name
                    query.parse_msg_seq = msg.seq
                    stage = _ST_AFTER_PARSE

                elif t == wire.FE_BIND:
                    if stage not in (
                        _ST_START,
                        _ST_AFTER_PARSE,
                        _ST_AFTER_EXECUTE,
                    ):
                        raise WireError(msg.seq, "Bind out of sequence")
                    req = wire.parse_bind(msg.payload, msg.seq)
                    if stage in (_ST_START, _ST_AFTER_EXECUTE) or query is None:
                        qid += 1
                        query = Query(
                            qid=qid,
                            group_id=group.group_id,
                            position=len(group.queries) + 1,
                        )
                        group.queries.append(query)
                        session.queries.append(query)
                    query.portal_name = req.portal_name
                    if not query.has_parse:
                        # The Bind names the statement; a preceding Parse did.
                        query.stmt_name = req.stmt_name
                    query.bind_msg_seq = msg.seq
                    stage = _ST_AFTER_BIND

                elif t == wire.FE_DESCRIBE:
                    if stage not in (_ST_AFTER_BIND, _ST_AFTER_DESCRIBE):
                        raise WireError(
                            msg.seq,
                            "portal Describe must follow a Bind in the same query",
                        )
                    req = wire.parse_describe(msg.payload, msg.seq)
                    if req.kind != "P":
                        raise WireError(
                            msg.seq,
                            f"only portal Describe is allowed, got {req.kind!r}",
                        )
                    if query is None or req.name != query.portal_name:
                        raise WireError(
                            msg.seq,
                            "Describe names a different portal than the Bind",
                        )
                    query.has_describe = True
                    query.describe_msg_seq = msg.seq
                    stage = _ST_AFTER_DESCRIBE

                elif t == wire.FE_EXECUTE:
                    if stage not in (_ST_AFTER_BIND, _ST_AFTER_DESCRIBE):
                        raise WireError(msg.seq, "Execute must follow a Bind")
                    req = wire.parse_execute(msg.payload, msg.seq)
                    if query is None or req.portal_name != query.portal_name:
                        raise WireError(
                            msg.seq,
                            "Execute names a different portal than the Bind",
                        )
                    if req.max_rows != 0:
                        raise WireError(
                            msg.seq,
                            "Execute row limit must be unlimited (0), got "
                            f"{req.max_rows}",
                        )
                    query.execute_msg_seq = msg.seq
                    stage = _ST_AFTER_EXECUTE

                else:
                    raise WireError(
                        msg.seq,
                        f"unsupported client message type {msg.type_char!r} "
                        "in extended-query pipeline recording",
                    )
            except WireError as exc:
                fatal_seq = exc.seq
                undetermined = [
                    q.qid for q in session.queries if q.status == UNDETERMINED
                ]
                session.warn(
                    exc.seq, f"client control stream unreadable: {exc.reason}"
                )
                session.control_failures.append(
                    ControlFailure(exc.seq, exc.reason, undetermined)
                )
                query = None
                stage = _ST_START
            continue

        # -------------------------------------------------------------- #
        # Server messages: drive the actual per-query outcomes
        # -------------------------------------------------------------- #
        t = msg.type_byte

        if t in _IGNORED_BACKEND:
            continue

        if in_resync:
            if t != wire.BE_READY_FOR_QUERY:
                continue
            in_resync = False
            in_recovery = False
            try:
                wire.parse_ready_for_query(msg.payload, msg.seq)
            except WireError as exc:
                session.warn(exc.seq, exc.reason)
            # The resync window may have swallowed whole Sync boundaries;
            # every query still queued loses its attribution.
            open_sync_groups.clear()
            while head < len(session.queries):
                advance()
            continue

        if t == wire.BE_READY_FOR_QUERY:
            try:
                wire.parse_ready_for_query(msg.payload, msg.seq)
            except WireError as exc:
                session.warn(exc.seq, exc.reason)
            in_recovery = False
            phase = None
            n_columns = None
            closed = open_sync_groups.pop(0) if open_sync_groups else None
            # A Z closes exactly one Sync window.  Error handling already
            # moved the head past the SKIPPED tail; only an unanswered query
            # still inside the window is settled here.
            cur = current_query()
            if (
                closed is not None
                and cur is not None
                and cur.group_id <= closed.group_id
                and cur.status == UNDETERMINED
            ):
                session.warn(
                    msg.seq,
                    f"ReadyForQuery closes group {closed.group_id} but query "
                    f"#{cur.qid} never produced a terminal response",
                )
                advance()
            continue

        current = current_query()
        if current is None and t != wire.BE_ERROR_RESPONSE:
            session.warn(
                msg.seq,
                f"backend message {msg.type_char!r} with no query in flight "
                "(ignored for attribution)",
            )
            continue

        if t == wire.BE_ERROR_RESPONSE:
            try:
                info = wire.parse_error_response(msg.payload, msg.seq)
            except WireError as exc:
                control_fault(msg, exc.reason)
                continue
            sqlstate = info.sqlstate or "?????"

            oldest_group = open_sync_groups[0] if open_sync_groups else None

            # The error belongs to the head query when that query is inside
            # the oldest open Sync window.  Otherwise the window has no
            # in-flight query (empty group, no queries at all yet, or the head
            # already belongs to a later pipelined group), so the error is the
            # Sync's own.
            belongs_to_query = (
                current is not None
                and oldest_group is not None
                and current.group_id == oldest_group.group_id
            )
            if not belongs_to_query:
                if oldest_group is None:
                    control_fault(
                        msg, "ErrorResponse cannot be tied to any Sync"
                    )
                    continue
                oldest_group.group_error_seq = msg.seq
                oldest_group.group_sqlstate = sqlstate
                oldest_group.group_error_message = info.message
                in_recovery = True
                _skip_group(session, oldest_group.group_id, msg.seq)
                advance_past_skipped()
                session.warn(
                    msg.seq,
                    f"error on Sync of group {oldest_group.group_id}: "
                    f"{sqlstate} {info.message or ''}".strip(),
                )
                continue

            # An error before any completion (e.g. a failing Parse) still
            # belongs to the head query.
            assert current is not None
            current.status = ERROR
            current.sqlstate = sqlstate
            current.error_message = info.message
            current.error_seq = msg.seq
            in_recovery = True
            _skip_group(session, current.group_id, msg.seq)
            advance_past_skipped()
            continue

        if in_recovery:
            control_fault(
                msg,
                f"unexpected {msg.type_char!r} while server is skipping to Sync",
            )
            continue

        if t == wire.BE_PARSE_COMPLETE:
            if phase is not None or not current.has_parse:
                control_fault(msg, "ParseComplete does not match any requested Parse")
                continue
            statements[current.stmt_name or ""] = current.requested_sql or ""
            phase = PHASE_BIND
            continue

        if t == wire.BE_PARAMETER_DESCRIPTION:
            control_fault(msg, "unexpected statement ParameterDescription 't'")
            continue

        if t == wire.BE_BIND_COMPLETE:
            # With no Parse the first response of the query lands here with
            # phase still None; after a ParseComplete it is PHASE_BIND.
            if phase not in (None, PHASE_BIND):
                control_fault(msg, "BindComplete out of sequence")
                continue
            stmt_name = current.stmt_name or ""
            if stmt_name not in statements:
                control_fault(
                    msg,
                    f"BindComplete for statement {stmt_name!r} that was never "
                    "successfully created",
                )
                continue
            current.effective_sql = statements[stmt_name]
            phase = PHASE_DESCRIBE if current.has_describe else PHASE_EXECUTE
            continue

        if t == wire.BE_ROW_DESCRIPTION:
            if phase not in (PHASE_DESCRIBE, PHASE_EXECUTE):
                control_fault(msg, "RowDescription out of sequence")
                continue
            try:
                rd = wire.parse_row_description(msg.payload, msg.seq)
                n_columns = len(rd.columns)
                current.n_columns = n_columns
            except WireError as exc:
                current.mark_corrupt(exc.seq, exc.reason)
                n_columns = None
            if phase == PHASE_DESCRIBE:
                phase = PHASE_EXECUTE
            continue

        if t == wire.BE_NO_DATA:
            if phase not in (PHASE_DESCRIBE, PHASE_EXECUTE):
                control_fault(msg, "NoData out of sequence")
                continue
            n_columns = 0
            current.n_columns = 0
            if phase == PHASE_DESCRIBE:
                phase = PHASE_EXECUTE
            continue

        if t == wire.BE_DATA_ROW:
            if phase != PHASE_EXECUTE:
                control_fault(msg, "DataRow before Execute started")
                continue
            current.rows_received += 1
            try:
                row = wire.parse_data_row(msg.payload, msg.seq)
            except WireError as exc:
                current.mark_corrupt(exc.seq, exc.reason)
                continue
            for problem in row.problems:
                current.mark_corrupt(msg.seq, problem)
            if n_columns is not None and len(row.columns) != n_columns:
                current.mark_corrupt(
                    msg.seq,
                    f"row has {len(row.columns)} column(s) but result description "
                    f"declares {n_columns}",
                )
            continue

        if t == wire.BE_COMMAND_COMPLETE:
            if phase != PHASE_EXECUTE:
                control_fault(msg, "CommandComplete out of sequence")
                continue
            try:
                tag = wire.parse_command_complete(msg.payload, msg.seq)
            except WireError as exc:
                current.mark_corrupt(exc.seq, exc.reason)
            else:
                current.command_tag = tag
            if current.status == UNDETERMINED:
                current.status = SUCCESS
            advance()
            continue

        if t == wire.BE_EMPTY_QUERY:
            if phase != PHASE_EXECUTE:
                control_fault(msg, "EmptyQueryResponse out of sequence")
                continue
            current.command_tag = "EMPTY QUERY"
            if current.status == UNDETERMINED:
                current.status = SUCCESS
            advance()
            continue

        if t == wire.BE_PORTAL_SUSPENDED:
            control_fault(msg, "PortalSuspended with unlimited Execute")
            continue

        if t == wire.BE_CLOSE_COMPLETE:
            control_fault(msg, "unexpected CloseComplete (no Close in scope)")
            continue

        if t in _COPY_BACKEND:
            control_fault(msg, "COPY sub-protocol is outside the SELECT/DML scope")
            continue

        session.warn(
            msg.seq,
            f"unrecognized backend message {msg.type_char!r} (kept, not attributed)",
        )

    return session


def _skip_group(session: Session, group_id: int, error_seq: int) -> None:
    """Mark every still-unanswered query of one group as server-skipped."""
    for q in session.queries:
        if q.group_id == group_id and q.status == UNDETERMINED:
            q.status = SKIPPED
            q.skipped_due_to_seq = error_seq
