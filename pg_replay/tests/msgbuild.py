"""Builders for PostgreSQL v3 protocol messages, used by the test-suite."""

from __future__ import annotations

import struct


def _frame(type_byte: int, payload: bytes) -> bytes:
    return bytes([type_byte]) + struct.pack(">I", len(payload) + 4) + payload


def _cstr(text: str) -> bytes:
    return text.encode("utf-8") + b"\x00"


# --------------------------------------------------------------------------- #
# Client messages
# --------------------------------------------------------------------------- #


def parse(stmt: str = "", query: str = "", param_oids: list[int] | None = None) -> bytes:
    payload = _cstr(stmt) + _cstr(query)
    payload += struct.pack(">h", len(param_oids or []))
    for oid in param_oids or []:
        payload += struct.pack(">I", oid)
    return _frame(ord("P"), payload)


def bind(
    portal: str = "",
    stmt: str = "",
    params: list[bytes | None] | None = None,
    formats: list[int] | None = None,
    result_formats: list[int] | None = None,
) -> bytes:
    params = params or []
    formats = formats or []
    result_formats = result_formats or []
    payload = _cstr(portal) + _cstr(stmt)
    payload += struct.pack(">h", len(formats))
    for fmt in formats:
        payload += struct.pack(">h", fmt)
    payload += struct.pack(">h", len(params))
    for value in params:
        if value is None:
            payload += struct.pack(">i", -1)
        else:
            payload += struct.pack(">i", len(value)) + value
    payload += struct.pack(">h", len(result_formats))
    for fmt in result_formats:
        payload += struct.pack(">h", fmt)
    return _frame(ord("B"), payload)


def describe_portal(portal: str = "") -> bytes:
    return _frame(ord("D"), b"P" + _cstr(portal))


def execute(portal: str = "", max_rows: int = 0) -> bytes:
    return _frame(ord("E"), _cstr(portal) + struct.pack(">I", max_rows))


def flush() -> bytes:
    return _frame(ord("H"), b"")


def sync() -> bytes:
    return _frame(ord("S"), b"")


# --------------------------------------------------------------------------- #
# Server messages
# --------------------------------------------------------------------------- #


def parse_complete() -> bytes:
    return _frame(ord("1"), b"")


def bind_complete() -> bytes:
    return _frame(ord("2"), b"")


def row_description(columns: list[tuple[str, int]]) -> bytes:
    payload = struct.pack(">h", len(columns))
    for name, oid in columns:
        payload += _cstr(name)
        # table oid, col attr, type oid, type size, typmod, format
        payload += struct.pack(">IhIhih", 0, 0, oid, -1, -1, 0)
    return _frame(ord("T"), payload)


def no_data() -> bytes:
    return _frame(ord("n"), b"")


def data_row(values: list[bytes | None]) -> bytes:
    payload = struct.pack(">h", len(values))
    for value in values:
        if value is None:
            payload += struct.pack(">i", -1)
        else:
            payload += struct.pack(">i", len(value)) + value
    return _frame(ord("D"), payload)


def command_complete(tag: str) -> bytes:
    return _frame(ord("C"), _cstr(tag))


def ready(status: str = "I") -> bytes:
    return _frame(ord("Z"), status.encode())


def error_response(sqlstate: str = "42601", message: str = "syntax error") -> bytes:
    payload = b"S" + _cstr("ERROR")
    payload += b"C" + _cstr(sqlstate)
    payload += b"M" + _cstr(message)
    payload += b"\x00"
    return _frame(ord("E"), payload)


def notice(message: str = "note") -> bytes:
    payload = b"S" + _cstr("NOTICE") + b"M" + _cstr(message) + b"\x00"
    return _frame(ord("N"), payload)
