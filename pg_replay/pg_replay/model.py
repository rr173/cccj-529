"""In-memory model of a replayed pipeline session."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# Execution statuses (what the server did with the command)
SUCCESS = "success"
ERROR = "error"
SKIPPED = "skipped"
UNDETERMINED = "undetermined"


@dataclass
class Corruption:
    """A recording-level defect found while decoding a query's result."""

    message_seq: int
    reason: str


@dataclass
class Query:
    qid: int
    group_id: int
    position: int  # 1-based position inside the Sync group
    # What the client requested
    has_parse: bool = False
    requested_sql: str | None = None
    stmt_name: str | None = None
    portal_name: str = ""
    has_describe: bool = False
    # What the server actually bound the portal to (may be an earlier statement)
    effective_sql: str | None = None
    # Outcome
    status: str = UNDETERMINED
    sqlstate: str | None = None
    error_message: str | None = None
    error_seq: int | None = None
    command_tag: str | None = None
    rows_received: int = 0
    n_columns: int | None = None
    corruptions: list[Corruption] = field(default_factory=list)
    skipped_due_to_seq: int | None = None
    parse_msg_seq: int | None = None
    bind_msg_seq: int | None = None
    describe_msg_seq: int | None = None
    execute_msg_seq: int | None = None

    @property
    def is_corrupt(self) -> bool:
        return bool(self.corruptions)

    @property
    def sql_text(self) -> str | None:
        """Best SQL template attributable to this query, server view first."""
        return self.effective_sql if self.effective_sql is not None else self.requested_sql

    def mark_corrupt(self, message_seq: int, reason: str) -> None:
        self.corruptions.append(Corruption(message_seq, reason))

    def to_dict(self) -> dict[str, Any]:
        return {
            "qid": self.qid,
            "group": self.group_id,
            "position": self.position,
            "requested_sql": self.requested_sql,
            "effective_sql": self.effective_sql,
            "statement": self.stmt_name,
            "portal": self.portal_name,
            "has_parse": self.has_parse,
            "has_describe": self.has_describe,
            "status": self.status,
            "corrupt": self.is_corrupt,
            "corruptions": [
                {"message_seq": c.message_seq, "reason": c.reason}
                for c in self.corruptions
            ],
            "sqlstate": self.sqlstate,
            "error_message": self.error_message,
            "error_message_seq": self.error_seq,
            "skipped_due_to_message_seq": self.skipped_due_to_seq,
            "command_tag": self.command_tag,
            "rows_received": self.rows_received,
            "columns": self.n_columns,
            "message_seqs": {
                "parse": self.parse_msg_seq,
                "bind": self.bind_msg_seq,
                "describe": self.describe_msg_seq,
                "execute": self.execute_msg_seq,
            },
        }


@dataclass
class Group:
    group_id: int
    sync_msg_seq: int | None = None
    queries: list[Query] = field(default_factory=list)
    # An ErrorResponse attributed to the Sync itself rather than to a query
    group_error_seq: int | None = None
    group_sqlstate: str | None = None
    group_error_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "group": self.group_id,
            "sync_message_seq": self.sync_msg_seq,
            "sync_error": (
                None
                if self.group_error_seq is None
                else {
                    "message_seq": self.group_error_seq,
                    "sqlstate": self.group_sqlstate,
                    "message": self.group_error_message,
                }
            ),
            "queries": [q.to_dict() for q in self.queries],
        }


@dataclass
class SessionWarning:
    message_seq: int | None
    reason: str


@dataclass
class ControlFailure:
    """Session-control information corruption: attribution boundary."""

    message_seq: int
    reason: str
    undetermined_qids: list[int]


@dataclass
class Session:
    messages: int
    groups: list[Group] = field(default_factory=list)
    queries: list[Query] = field(default_factory=list)
    warnings: list[SessionWarning] = field(default_factory=list)
    control_failures: list[ControlFailure] = field(default_factory=list)

    def warn(self, message_seq: int | None, reason: str) -> None:
        self.warnings.append(SessionWarning(message_seq, reason))

    def to_dict(self) -> dict[str, Any]:
        return {
            "messages": self.messages,
            "groups": [g.to_dict() for g in self.groups],
            "control_failures": [
                {
                    "message_seq": cf.message_seq,
                    "reason": cf.reason,
                    "undetermined_qids": cf.undetermined_qids,
                }
                for cf in self.control_failures
            ],
            "warnings": [
                {"message_seq": w.message_seq, "reason": w.reason}
                for w in self.warnings
            ],
        }
