"""Human-readable and JSON rendering of a replayed session."""

from __future__ import annotations

import json as _json
from typing import Any

from .model import ERROR, SKIPPED, SUCCESS, UNDETERMINED, Query, Session

_STATUS_TEXT = {
    SUCCESS: "成功",
    ERROR: "报错",
    SKIPPED: "跳过",
    UNDETERMINED: "未确定",
}


def _shorten(sql: str | None, limit: int = 100) -> str:
    if sql is None:
        return "<无法确定 SQL>"
    compact = " ".join(sql.split())
    if len(compact) > limit:
        compact = compact[: limit - 1] + "…"
    return compact


def _query_line(q: Query) -> str:
    head = f"  - 查询 #{q.qid} (组 {q.group_id}, 组内位置 {q.position})"
    lines = [head]
    sql = q.sql_text
    lines.append(f"      SQL 模板: {_shorten(sql)}")
    if q.effective_sql is None and q.requested_sql is not None:
        lines.append("      (该 SQL 来自客户端请求，服务器未确认归属)")
    if q.stmt_name:
        lines.append(f"      命名语句: {q.stmt_name!r}")
    else:
        lines.append("      命名语句: <未命名>")
    portal = repr(q.portal_name) if q.portal_name else "<未命名门户>"
    lines.append(f"      门户: {portal}")

    status = _STATUS_TEXT[q.status]
    if q.status == SUCCESS:
        tag = q.command_tag or "<缺少命令标签>"
        lines.append(f"      执行结果: {status} | 命令标签 {tag!r} | 收到数据行 {q.rows_received}")
        if q.n_columns is not None:
            lines[-1] += f" | 结果列数 {q.n_columns}"
    elif q.status == ERROR:
        lines.append(
            f"      执行结果: {status} | SQLSTATE {q.sqlstate} "
            f"| 服务器消息: {q.error_message or '<无>'} (消息 #{q.error_seq})"
        )
    elif q.status == SKIPPED:
        lines.append(
            f"      执行结果: {status} | 同组错误后被服务器跳过 "
            f"(错误消息 #{q.skipped_due_to_seq})"
        )
    else:
        lines.append("      执行结果: 未确定 | 录制结束前没有足够证据判定")

    for c in q.corruptions:
        lines.append(f"      !! 录制损坏 @消息 #{c.message_seq}: {c.reason}")
    return "\n".join(lines)


def render_text(session: Session) -> str:
    out: list[str] = []
    out.append(f"录制消息总数: {session.messages}")
    n_groups = len(session.groups)
    n_queries = len(session.queries)
    out.append(f"Sync 组: {n_groups}，查询: {n_queries}")
    out.append("")

    for group in session.groups:
        out.append(f"Sync 组 {group.group_id} (Sync 消息 #{group.sync_msg_seq or '?'})")
        if group.group_error_seq is not None:
            out.append(
                f"  ! Sync 本身报错 @消息 #{group.group_error_seq}: "
                f"SQLSTATE {group.group_sqlstate} - {group.group_error_message or ''}"
            )
        if not group.queries:
            out.append("  (空组，无查询)")
        for q in group.queries:
            out.append(_query_line(q))
        out.append("")

    if session.control_failures:
        out.append("会话控制信息损坏（归属范围受限）:")
        for cf in session.control_failures:
            rng = (
                "查询 #" + ", #".join(str(x) for x in cf.undetermined_qids)
                if cf.undetermined_qids
                else "无受影响查询"
            )
            out.append(f"  - 消息 #{cf.message_seq}: {cf.reason}；无法判定范围: {rng}")
        out.append("")

    if session.warnings:
        out.append("其他会话告警:")
        for w in session.warnings:
            where = f"消息 #{w.message_seq}" if w.message_seq is not None else "会话"
            out.append(f"  - {where}: {w.reason}")
        out.append("")

    return "\n".join(out).rstrip() + "\n"


def render_json(session: Session) -> str:
    payload: dict[str, Any] = session.to_dict()
    return _json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
