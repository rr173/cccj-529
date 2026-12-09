"""PostgreSQL frontend/backend v3 wire-message parsing.

Only the message types that can occur in an authenticated extended-query
pipeline session are understood.  Every parser is defensive: a malformed
payload raises :class:`WireError` carrying the 1-based recording sequence
number of the offending message.  Message boundaries themselves are trusted
by the recording provider.
"""

from __future__ import annotations

from dataclasses import dataclass

# Frontend message type bytes
FE_PARSE = ord("P")
FE_BIND = ord("B")
FE_DESCRIBE = ord("D")
FE_EXECUTE = ord("E")
FE_FLUSH = ord("H")
FE_SYNC = ord("S")
FE_TERMINATE = ord("X")

# Backend message type bytes
BE_PARSE_COMPLETE = ord("1")
BE_BIND_COMPLETE = ord("2")
BE_CLOSE_COMPLETE = ord("3")
BE_ROW_DESCRIPTION = ord("T")
BE_DATA_ROW = ord("D")
BE_COMMAND_COMPLETE = ord("C")
BE_READY_FOR_QUERY = ord("Z")
BE_NO_DATA = ord("n")
BE_ERROR_RESPONSE = ord("E")
BE_NOTICE_RESPONSE = ord("N")
BE_NOTIFICATION = ord("A")
BE_PARAMETER_STATUS = ord("S")
BE_PORTAL_SUSPENDED = ord("s")
BE_EMPTY_QUERY = ord("I")
BE_PARAMETER_DESCRIPTION = ord("t")
BE_COPY_IN_RESPONSE = ord("G")
BE_COPY_OUT_RESPONSE = ord("H")
BE_COPY_BOTH_RESPONSE = ord("W")


class WireError(Exception):
    """A protocol message cannot be decoded."""

    def __init__(self, seq: int, reason: str):
        super().__init__(f"message #{seq}: {reason}")
        self.seq = seq
        self.reason = reason


@dataclass
class Message:
    """One recorded protocol message."""

    seq: int
    direction: str  # "C" (client->server) or "S" (server->client)
    type_byte: int
    payload: bytes

    @property
    def type_char(self) -> str:
        return chr(self.type_byte)


def cstring(buf: bytes, start: int, seq: int) -> tuple[str, int]:
    """Decode a zero-terminated UTF-8 string starting at *start*.

    Returns the string and the position just past the terminating NUL.
    """
    end = buf.find(b"\x00", start)
    if end < 0:
        raise WireError(seq, "unterminated C string")
    try:
        text = buf[start:end].decode("utf-8")
    except UnicodeDecodeError as exc:
        raise WireError(seq, f"invalid UTF-8 in C string: {exc}") from exc
    return text, end + 1


def i16(buf: bytes, at: int, seq: int, what: str) -> int:
    if at + 2 > len(buf):
        raise WireError(seq, f"truncated int2 reading {what}")
    return int.from_bytes(buf[at:at + 2], "big")


def i32(buf: bytes, at: int, seq: int, what: str) -> int:
    if at + 4 > len(buf):
        raise WireError(seq, f"truncated int4 reading {what}")
    return int.from_bytes(buf[at:at + 4], "big")


# --------------------------------------------------------------------------- #
# Frontend message payloads
# --------------------------------------------------------------------------- #


@dataclass
class ParseRequest:
    stmt_name: str
    query: str
    param_oids: list[int]


@dataclass
class BindRequest:
    portal_name: str
    stmt_name: str
    param_formats: list[int]
    param_values: list[bytes | None]
    result_formats: list[int]


@dataclass
class DescribeRequest:
    kind: str  # "S" statement or "P" portal
    name: str


@dataclass
class ExecuteRequest:
    portal_name: str
    max_rows: int


def parse_parse(payload: bytes, seq: int) -> ParseRequest:
    try:
        stmt_name, pos = cstring(payload, 0, seq)
        query, pos = cstring(payload, pos, seq)
        nparams = i16(payload, pos, seq, "parameter count")
        pos += 2
        oids: list[int] = []
        for i in range(nparams):
            oids.append(i32(payload, pos, seq, f"parameter OID #{i + 1}"))
            pos += 4
    except WireError:
        raise
    if pos != len(payload):
        raise WireError(seq, "Parse message has %d trailing bytes" % (len(payload) - pos))
    return ParseRequest(stmt_name, query, oids)


def parse_bind(payload: bytes, seq: int) -> BindRequest:
    portal, pos = cstring(payload, 0, seq)
    stmt, pos = cstring(payload, pos, seq)
    nfmt = i16(payload, pos, seq, "parameter format count")
    pos += 2
    formats: list[int] = []
    for i in range(nfmt):
        formats.append(i16(payload, pos, seq, f"parameter format #{i + 1}"))
        pos += 2
    nvals = i16(payload, pos, seq, "parameter value count")
    pos += 2
    values: list[bytes | None] = []
    for i in range(nvals):
        length = i32(payload, pos, seq, f"parameter length #{i + 1}")
        pos += 4
        if length == -1:
            values.append(None)
        else:
            if length < 0:
                raise WireError(seq, f"parameter #{i + 1} has negative length {length}")
            if pos + length > len(payload):
                raise WireError(seq, f"parameter #{i + 1} value overruns Bind message")
            values.append(bytes(payload[pos:pos + length]))
            pos += length
    nrfmt = i16(payload, pos, seq, "result format count")
    pos += 2
    rformats: list[int] = []
    for i in range(nrfmt):
        rformats.append(i16(payload, pos, seq, f"result format #{i + 1}"))
        pos += 2
    if pos != len(payload):
        raise WireError(seq, "Bind message has %d trailing bytes" % (len(payload) - pos))
    return BindRequest(portal, stmt, formats, values, rformats)


def parse_describe(payload: bytes, seq: int) -> DescribeRequest:
    if len(payload) < 1:
        raise WireError(seq, "empty Describe message")
    kind = chr(payload[0])
    if kind not in ("S", "P"):
        raise WireError(seq, f"Describe target {kind!r} is neither S nor P")
    name, pos = cstring(payload, 1, seq)
    if pos != len(payload):
        raise WireError(seq, "Describe message has trailing bytes")
    return DescribeRequest(kind, name)


def parse_execute(payload: bytes, seq: int) -> ExecuteRequest:
    portal, pos = cstring(payload, 0, seq)
    if len(payload) - pos != 4:
        raise WireError(seq, "Execute message must end with a 4-byte row limit")
    max_rows = i32(payload, pos, seq, "max rows")
    return ExecuteRequest(portal, max_rows)


# --------------------------------------------------------------------------- #
# Backend message payloads
# --------------------------------------------------------------------------- #


@dataclass
class RowDescription:
    columns: list[tuple[str, int, int, int, int, int, int]]


def parse_row_description(payload: bytes, seq: int) -> RowDescription:
    nfields = i16(payload, 0, seq, "field count")
    pos = 2
    cols = []
    for i in range(nfields):
        name, pos = cstring(payload, pos, seq)
        if pos + 18 > len(payload):
            raise WireError(seq, f"RowDescription field #{i + 1} truncated")
        table_oid = int.from_bytes(payload[pos:pos + 4], "big")
        col_attr = int.from_bytes(payload[pos + 4:pos + 6], "big")
        type_oid = int.from_bytes(payload[pos + 6:pos + 10], "big")
        type_size = int.from_bytes(payload[pos + 10:pos + 12], "big", signed=True)
        type_mod = int.from_bytes(payload[pos + 12:pos + 16], "big", signed=True)
        fmt = int.from_bytes(payload[pos + 16:pos + 18], "big")
        pos += 18
        cols.append((name, table_oid, col_attr, type_oid, type_size, type_mod, fmt))
    if pos != len(payload):
        raise WireError(seq, "RowDescription has %d trailing bytes" % (len(payload) - pos))
    return RowDescription(cols)


@dataclass
class DataRow:
    columns: list[bytes | None]
    problems: list[str]


def parse_data_row(payload: bytes, seq: int) -> DataRow:
    """Decode a DataRow, collecting (not raising) content-level problems.

    Structural problems that make further parsing ambiguous raise
    :class:`WireError`; column-level problems such as an overrun length are
    recorded in ``problems`` so the replay engine can flag the query while
    continuing to consume later messages.
    """
    ncols = i16(payload, 0, seq, "column count")
    pos = 2
    values: list[bytes | None] = []
    problems: list[str] = []
    if ncols < 0:
        raise WireError(seq, f"DataRow column count is negative ({ncols})")
    for i in range(ncols):
        if pos + 4 > len(payload):
            raise WireError(
                seq, f"DataRow truncated: column #{i + 1} length header missing"
            )
        length = int.from_bytes(payload[pos:pos + 4], "big", signed=True)
        pos += 4
        if length == -1:
            values.append(None)
            continue
        if length < 0:
            raise WireError(seq, f"column #{i + 1} has negative length {length}")
        if pos + length > len(payload):
            problems.append(
                f"column #{i + 1} declares {length} bytes but only "
                f"{len(payload) - pos} remain"
            )
            # Consume the rest; subsequent columns cannot be trusted either,
            # but keep decoding their headers up to the message boundary so
            # the recorded column count is still reported.
            values.append(bytes(payload[pos:]))
            pos = len(payload)
            continue
        values.append(bytes(payload[pos:pos + length]))
        pos += length
    if pos < len(payload):
        problems.append(
            f"{len(payload) - pos} trailing byte(s) after last column"
        )
    return DataRow(values, problems)


@dataclass
class ErrorResponseInfo:
    fields: dict[str, str]

    @property
    def sqlstate(self) -> str | None:
        return self.fields.get("C")

    @property
    def message(self) -> str | None:
        return self.fields.get("M")

    @property
    def severity(self) -> str | None:
        return self.fields.get("S")


def parse_error_response(payload: bytes, seq: int) -> ErrorResponseInfo:
    fields: dict[str, str] = {}
    pos = 0
    while pos < len(payload):
        code = chr(payload[pos])
        pos += 1
        if code == "\x00":
            break
        value, pos = cstring(payload, pos, seq)
        fields[code] = value
    if not payload or payload[-1] != 0:
        raise WireError(seq, "ErrorResponse is not NUL terminated")
    return ErrorResponseInfo(fields)


def parse_command_complete(payload: bytes, seq: int) -> str:
    if not payload or payload[-1] != 0:
        raise WireError(seq, "CommandComplete tag is not NUL terminated")
    try:
        return payload[:-1].decode("utf-8")
    except UnicodeDecodeError as exc:
        raise WireError(seq, f"invalid UTF-8 in command tag: {exc}") from exc


def parse_ready_for_query(payload: bytes, seq: int) -> str:
    if len(payload) != 1:
        raise WireError(seq, "ReadyForQuery must carry exactly one status byte")
    status = chr(payload[0])
    if status not in ("I", "T", "E"):
        raise WireError(seq, f"unknown ReadyForQuery status {status!r}")
    return status
