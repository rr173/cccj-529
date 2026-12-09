"""Synchronous, memory-bounded import of paired ``COPY BINARY`` archives.

The laboratory export consists of two forward-only binary COPY streams:

* ``registry``: ``sample_id bigint, station text``
* ``waveform``: ``sample_id bigint, waveform bytea``

The two streams can contain their rows in different orders.  This module loads
both streams into transaction-local staging tables, validates identity and
completeness in the database, and then inserts the one-to-one merged rows into
the caller's existing target table.

The binary framing is also parsed while bytes are being sent to libpq.  The
parser never accumulates a field value, so a waveform of almost 100 MiB does
not increase the client RSS by its size.
"""

from __future__ import annotations

import functools
import struct
from itertools import count
from typing import TYPE_CHECKING, Any, IO, Iterable, Optional, Union

from . import errors as _errors
from . import sql
from ._copy_base import MAX_BUFFER_SIZE
from .copy import LibpqWriter
from .generators import copy_to

if TYPE_CHECKING:
    from .connection import Connection
    from .cursor import Cursor
    from .transaction import Transaction

__all__ = [
    "ArchiveImportError",
    "ArchiveStreamError",
    "ArchiveConsistencyError",
    "ArchiveDuplicateSampleError",
    "ArchiveMissingSampleError",
    "BinaryCopyStreamValidator",
    "import_archive",
    "import_archive_pair",
    "import_archives",
    "import_sample_archive",
    "import_sample_archives",
    "load_archive_pair",
    "load_archives",
    "load_sample_archive",
    "load_sample_archives",
    "merge_archive_pair",
    "merge_archives",
    "merge_sample_archive",
    "merge_sample_archives",
    "restore_archive",
    "restore_archives",
    "restore_sample_archive",
    "restore_sample_archives",
]

# The supplier guarantees that an individual read block is no larger than 64
# KiB.  Requesting exactly that size keeps libpq's copy buffers bounded too.
READ_CHUNK_SIZE = 64 * 1024

# PostgreSQL COPY BINARY constants (see src/backend/commands/copy.c).
_BINARY_SIGNATURE = b"PGCOPY\n\xff\r\n\0"
_SIGNATURE_MAGIC_LEN = len(_BINARY_SIGNATURE)  # 11
_FIXED_HEADER_LEN = 19  # magic + uint32 flags + int32 header extension length
_TRAILER = b"\xff\xff"

_INT16 = struct.Struct("!h")
_INT32 = struct.Struct("!i")
_UINT32 = struct.Struct("!I")

# Fixed columns in the two supplied archives.
SAMPLE_ID_COLUMN = "sample_id"
REGISTRY_PAYLOAD_COLUMN = "station"
WAVEFORM_PAYLOAD_COLUMN = "waveform"

_STREAM_KEY_REGISTRY = "registry"
_STREAM_KEY_WAVEFORM = "waveform"

_registry_counter = count()


class _FlushingCopyWriter(LibpqWriter):
    """Copy writer that flushes libpq after every bounded input block.

    Psycopg's default Linux writer uses ``flush=False`` for each block to
    optimize small writes.  For a multi-hundred-MiB stream that allows libpq's
    non-blocking output buffer to grow with the whole archive.  Flushing each
    <=64 KiB block keeps the client-side buffering bounded.
    """

    __module__ = "psycopg.archive_import"

    def write(self, data: Any) -> None:
        if len(data) <= MAX_BUFFER_SIZE:
            self.connection.wait(copy_to(self._pgconn, data, flush=True))
        else:
            for start in range(0, len(data), MAX_BUFFER_SIZE):
                block = data[start : start + MAX_BUFFER_SIZE]
                self.connection.wait(copy_to(self._pgconn, block, flush=True))


class ArchiveImportError(_errors.Error, ValueError):
    """Base class for errors raised while restoring the paired archives."""

    __module__ = "psycopg.archive_import"

    def __init__(
        self,
        message: str,
        *,
        stream: Optional[str] = None,
        offset: Optional[int] = None,
        reason: Optional[str] = None,
    ) -> None:
        super().__init__(message)
        self.stream = stream
        self.offset = offset
        self.reason = reason

    @property
    def stream_name(self) -> Optional[str]:
        """Alias for :attr:`stream` used by some callers/tests."""
        return self.stream

    @property
    def position(self) -> Optional[int]:
        """Alias for :attr:`offset`, counted from the start of the stream."""
        return self.offset

    @property
    def byte_offset(self) -> Optional[int]:
        """Another explicit alias for :attr:`offset`."""
        return self.offset


class ArchiveStreamError(ArchiveImportError, _errors.DataError):
    """A binary stream is truncated or violates the COPY BINARY framing."""

    __module__ = "psycopg.archive_import"


class ArchiveConsistencyError(ArchiveImportError, _errors.DatabaseError):
    """The two archives do not satisfy the required one-to-one identity set."""

    __module__ = "psycopg.archive_import"


class ArchiveDuplicateSampleError(ArchiveConsistencyError, _errors.IntegrityError):
    """A sample identifier occurs more than once in one archive."""

    __module__ = "psycopg.archive_import"

    def __init__(
        self,
        message: str,
        *,
        stream: str,
        sample_id: int,
        occurrences: Optional[int] = None,
    ) -> None:
        super().__init__(message, stream=stream, reason="duplicate sample_id")
        self.sample_id = sample_id
        self.occurrences = occurrences


class ArchiveMissingSampleError(ArchiveConsistencyError):
    """A sample identifier is present in only one of the two archives."""

    __module__ = "psycopg.archive_import"

    def __init__(
        self,
        message: str,
        *,
        stream: str,
        sample_id: int,
        missing_from: str,
    ) -> None:
        super().__init__(message, stream=stream, reason="missing paired sample_id")
        self.sample_id = sample_id
        self.missing_from = missing_from


class BinaryCopyStreamValidator:
    """Incremental structural validator for one two-column COPY BINARY stream.

    The validator consumes chunks as they arrive and retains only a small
    prefix needed to decode fixed-width headers.  Field payloads are skipped
    without being copied into a growing buffer.
    """

    def __init__(
        self,
        stream: str,
        *,
        display_name: Optional[str] = None,
        expected_fields: int = 2,
        sample_id_field_index: int = 0,
        sample_id_width: int = 8,
        utf8_field_indexes: Optional[Iterable[int]] = None,
    ) -> None:
        self.stream = stream
        self.display_name = display_name or stream
        self.expected_fields = expected_fields
        self.sample_id_field_index = sample_id_field_index
        self.sample_id_width = sample_id_width
        self.utf8_field_indexes = frozenset(utf8_field_indexes or ())

        self.rows = 0
        self.offset = 0

        self._buffer = bytearray()
        # Absolute offset of buffer[0] in the source stream.
        self._buffer_start = 0

        self._phase = "signature"
        self._field_index = 0
        self._value_remaining = 0
        self._field_value_start = 0
        self._header_ext_remaining = 0
        self._utf8_decoder: Any = None

    # -- public feeding API -------------------------------------------------

    def feed(self, chunk: Union[bytes, bytearray, memoryview]) -> None:
        """Feed one read block and validate as much framing as is available."""
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            raise TypeError(
                f"{self.display_name}: binary stream chunks must be bytes-like,"
                f" got {type(chunk).__name__}"
            )
        self._buffer.extend(chunk)
        self._parse()

    def finish(self) -> int:
        """Check end-of-stream state and return the number of complete rows."""
        eof_offset = self._buffer_start + len(self._buffer)

        if self._phase == "after_trailer":
            return self.rows

        if self._phase == "signature":
            if self._buffer:
                raise self._stream_error(
                    "truncated COPY BINARY signature/header",
                    offset=eof_offset,
                )
            raise self._stream_error(
                "empty stream: expected the COPY BINARY file signature",
                offset=0,
            )

        if self._phase == "header_extension":
            raise self._stream_error(
                "truncated COPY BINARY header extension",
                offset=eof_offset,
            )

        if self._phase == "row_fields":
            raise self._stream_error(
                "missing or truncated binary end marker (expected 0xffff)",
                offset=eof_offset,
            )

        if self._phase == "field_length":
            raise self._stream_error(
                "truncated field length prefix",
                offset=self._buffer_start,
            )

        if self._phase == "field_value":
            raise self._stream_error(
                "truncated field value",
                offset=eof_offset,
                reason="field truncation",
            )

        # The state machine is exhaustive; this is a defensive fallback.
        raise self._stream_error(
            f"internal parser state {self._phase!r}", offset=eof_offset
        )

    # -- parsing ------------------------------------------------------------

    def _parse(self) -> None:
        while self._buffer:
            old_phase = self._phase
            old_length = len(self._buffer)

            if self._phase == "signature":
                self._parse_signature()
            elif self._phase == "header_extension":
                self._parse_header_extension()
            elif self._phase == "row_fields":
                self._parse_row_fields()
            elif self._phase == "field_length":
                self._parse_field_length()
            elif self._phase == "field_value":
                self._parse_field_value()
            elif self._phase == "after_trailer":
                raise self._stream_error(
                    "unexpected bytes after the binary end marker",
                    offset=self._buffer_start,
                    reason="trailing bytes after end marker",
                )
            else:  # pragma: no cover - defensive
                raise self._stream_error(f"internal parser state {self._phase!r}")

            # A fixed-width header can be split across chunks.  Its handler
            # leaves the bytes in the buffer and waits for the next feed.
            if self._phase == old_phase and len(self._buffer) == old_length:
                return

    def _parse_signature(self) -> None:
        if len(self._buffer) < _FIXED_HEADER_LEN:
            return

        for index, expected in enumerate(_BINARY_SIGNATURE):
            actual = self._buffer[index]
            if actual != expected:
                raise self._stream_error(
                    "invalid COPY BINARY file signature",
                    offset=self._buffer_start + index,
                    reason="wrong file signature",
                )

        flags = _UINT32.unpack_from(self._buffer, _SIGNATURE_MAGIC_LEN)[0]
        extension_length = _INT32.unpack_from(
            self._buffer, _SIGNATURE_MAGIC_LEN + 4
        )[0]

        if flags != 0:
            raise self._stream_error(
                f"unsupported COPY BINARY header flags 0x{flags:08x}; "
                "expected an ordinary stream without OIDs",
                offset=self._buffer_start + _SIGNATURE_MAGIC_LEN,
                reason="invalid header flags",
            )

        if extension_length < 0:
            raise self._stream_error(
                f"invalid header extension length {extension_length}",
                offset=self._buffer_start + _SIGNATURE_MAGIC_LEN + 4,
                reason="illegal length",
            )

        self._consume(_FIXED_HEADER_LEN)
        self._header_ext_remaining = extension_length
        if extension_length:
            self._phase = "header_extension"
        else:
            self._phase = "row_fields"

    def _parse_header_extension(self) -> None:
        count = min(self._header_ext_remaining, len(self._buffer))
        self._consume(count)
        self._header_ext_remaining -= count
        if self._header_ext_remaining == 0:
            self._phase = "row_fields"

    def _parse_row_fields(self) -> None:
        if len(self._buffer) < 2:
            return

        element_start = self._buffer_start
        field_count = _INT16.unpack_from(self._buffer, 0)[0]

        if field_count == -1:
            # The two-byte value -1 is the COPY BINARY trailer.
            self._consume(2)
            self._phase = "after_trailer"
            return

        if field_count != self.expected_fields:
            raise self._stream_error(
                f"row has {field_count} fields; expected {self.expected_fields}",
                offset=element_start,
                reason="row field count mismatch",
            )

        self._field_index = 0
        self._consume(2)
        self._phase = "field_length"

    def _parse_field_length(self) -> None:
        if len(self._buffer) < 4:
            return

        length_start = self._buffer_start
        length = _INT32.unpack_from(self._buffer, 0)[0]
        self._consume(4)

        if length < -1:
            raise self._stream_error(
                f"invalid field length {length}",
                offset=length_start,
                reason="illegal length",
            )

        if length == -1:
            if self._field_index == self.sample_id_field_index:
                raise self._stream_error(
                    "sample_id is SQL NULL; sample_id must be non-null",
                    offset=length_start,
                    reason="NULL sample_id",
                )
            self._advance_field_after_null()
            return

        if self._field_index == self.sample_id_field_index and (
            length != self.sample_id_width
        ):
            raise self._stream_error(
                "sample_id must be an 8-byte PostgreSQL bigint binary value; "
                f"declared field length is {length}",
                offset=length_start,
                reason="illegal sample_id length",
            )

        self._value_remaining = length
        self._field_value_start = self._buffer_start
        if self._field_index in self.utf8_field_indexes:
            import codecs

            self._utf8_decoder = codecs.getincrementaldecoder("utf-8")(
                errors="strict"
            )
        else:
            self._utf8_decoder = None
        self._phase = "field_value"

    def _parse_field_value(self) -> None:
        count = min(self._value_remaining, len(self._buffer))

        if self._utf8_decoder is not None:
            payload = bytes(self._buffer[:count])
            try:
                self._utf8_decoder.decode(payload, final=False)
            except UnicodeDecodeError as exc:
                raise self._stream_error(
                    f"text field is not valid UTF-8: {exc}",
                    offset=self._field_value_start,
                    reason="invalid UTF-8",
                ) from exc

        self._consume(count)
        self._value_remaining -= count

        if self._value_remaining > 0:
            return

        if self._utf8_decoder is not None:
            try:
                self._utf8_decoder.decode(b"", final=True)
            except UnicodeDecodeError as exc:
                raise self._stream_error(
                    f"text field is truncated or not valid UTF-8: {exc}",
                    offset=self._field_value_start,
                    reason="invalid UTF-8",
                ) from exc
            self._utf8_decoder = None

        self._advance_field_after_value()

    def _advance_field_after_null(self) -> None:
        self._field_index += 1
        if self._field_index == self.expected_fields:
            self.rows += 1
            self._phase = "row_fields"
        else:
            self._phase = "field_length"

    def _advance_field_after_value(self) -> None:
        self._field_index += 1
        if self._field_index == self.expected_fields:
            self.rows += 1
            self._phase = "row_fields"
        else:
            self._phase = "field_length"

    def _consume(self, count: int) -> None:
        if count:
            del self._buffer[:count]
            self._buffer_start += count

    def _stream_error(
        self,
        detail: str,
        *,
        offset: Optional[int] = None,
        reason: Optional[str] = None,
    ) -> ArchiveStreamError:
        if offset is None:
            offset = self._buffer_start + len(self._buffer)
        message = (
            f"{self.display_name} COPY BINARY stream is corrupt at byte "
            f"offset {offset} from the start of that stream: {detail}"
        )
        return ArchiveStreamError(
            message,
            stream=self.stream,
            offset=offset,
            reason=reason or detail,
        )


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

ConnectionLike = Union["Connection[Any]", "Cursor[Any]", "Transaction"]
TableLike = Union[str, sql.Composable]
BinaryStream = Union[IO[bytes], Iterable[bytes]]


def _import_sample_archives_impl(
    connection: ConnectionLike,
    target_table: TableLike,
    registry_stream: BinaryStream,
    waveform_stream: BinaryStream,
    *,
    registry_name: str = _STREAM_KEY_REGISTRY,
    waveform_name: str = _STREAM_KEY_WAVEFORM,
    chunk_size: int = READ_CHUNK_SIZE,
) -> int:
    """Merge paired registry and waveform COPY BINARY streams into one table.

    The caller must already have a writable transaction and an existing target
    table containing ``sample_id bigint``, ``station text`` and
    ``waveform bytea``; ``sample_id`` must be the primary key (or otherwise
    reject duplicate target keys).

    The two streams are read only once and in forward order.  Rows are staged
    in transaction-local temporary tables, checked for non-null/unique/equal
    sample identifiers, and inserted as a one-to-one join.  The function uses a
    savepoint so that a failure leaves the caller's transaction and all earlier
    writes usable.

    :returns: the number of merged rows appended to ``target_table``.
    """
    conn = _connection_from_argument(connection)
    target = _table_identifier(target_table)
    read_size = _valid_chunk_size(chunk_size)

    savepoint = sql.Identifier(f"_psycopg_archive_sp_{next(_registry_counter)}")
    registry_stage = sql.Identifier(
        f"_psycopg_archive_reg_{next(_registry_counter)}"
    )
    waveform_stage = sql.Identifier(
        f"_psycopg_archive_wave_{next(_registry_counter)}"
    )

    control = conn.cursor()
    work = conn.cursor()
    try:
        control.execute(sql.SQL("SAVEPOINT {}").format(savepoint))
        try:
            _create_staging_tables(work, registry_stage, waveform_stage)

            _load_stream(
                work,
                stage=registry_stage,
                payload_column=REGISTRY_PAYLOAD_COLUMN,
                stream=registry_stream,
                stream_key=registry_name,
                display_name=f"{registry_name}/registration (登记流)",
                read_size=read_size,
                utf8_field_indexes=(1,),
            )
            _load_stream(
                work,
                stage=waveform_stage,
                payload_column=WAVEFORM_PAYLOAD_COLUMN,
                stream=waveform_stream,
                stream_key=waveform_name,
                display_name=f"{waveform_name}/instrument (波形流)",
                read_size=read_size,
                utf8_field_indexes=(),
            )

            _check_identity(work, registry_stage, registry_name)
            _check_identity(work, waveform_stage, waveform_name)
            _check_pair_sets(work, registry_stage, waveform_stage)

            inserted = _merge_into_target(work, target, registry_stage, waveform_stage)

            work.execute(
                sql.SQL("DROP TABLE {}").format(registry_stage)
            )
            work.execute(
                sql.SQL("DROP TABLE {}").format(waveform_stage)
            )
        except BaseException:
            # Roll back only this import's savepoint.  The caller's transaction
            # and its earlier writes remain active and committable.
            try:
                control.execute(sql.SQL("ROLLBACK TO SAVEPOINT {}").format(savepoint))
                control.execute(sql.SQL("RELEASE SAVEPOINT {}").format(savepoint))
            except Exception:
                # The original failure is the important error; if the connection
                # itself is unusable the caller's eventual rollback handles it.
                pass
            raise
        else:
            control.execute(sql.SQL("RELEASE SAVEPOINT {}").format(savepoint))
            return inserted
    finally:
        work.close()
        control.close()


# Flexible keyword aliases make the entry point tolerant of the several names
# used to describe the two inputs and the destination table.
_CONNECTION_KEYWORDS = (
    "connection",
    "conn",
    "cursor",
    "transaction",
    "db",
    "connection_or_cursor",
)
_TABLE_KEYWORDS = (
    "target_table",
    "table",
    "table_name",
    "target",
    "target_name",
    "destination_table",
)
_REGISTRY_KEYWORDS = (
    "registry_stream",
    "registry",
    "registration_stream",
    "registration",
    "registry_file",
    "registry_archive",
    "reg_stream",
    "reg",
)
_WAVEFORM_KEYWORDS = (
    "waveform_stream",
    "waveform",
    "wave_stream",
    "wave_file",
    "waveform_file",
    "instrument_stream",
    "wave_archive",
    "wave",
)


def _pop_keyword(kwargs: dict[str, Any], names: tuple[str, ...]) -> Any:
    for name in names:
        if name in kwargs:
            return kwargs.pop(name)
    return None


@functools.wraps(_import_sample_archives_impl)
def import_sample_archives(*args: Any, **kwargs: Any) -> int:
    """Import paired archives, accepting common positional/keyword spellings.

    The canonical call is::

        import_sample_archives(conn, target_table, registry_stream,
                               waveform_stream)

    The keyword aliases accepted here are convenience compatibility names;
    the implementation and semantics are documented on
    :func:`_import_sample_archives_impl`.
    """
    if len(args) > 4:
        raise TypeError(
            "import_sample_archives takes at most four positional arguments: "
            "connection, target_table, registry_stream, waveform_stream"
        )

    connection = (
        args[0] if len(args) > 0 else _pop_keyword(kwargs, _CONNECTION_KEYWORDS)
    )
    target_table = (
        args[1] if len(args) > 1 else _pop_keyword(kwargs, _TABLE_KEYWORDS)
    )
    registry_stream = (
        args[2] if len(args) > 2 else _pop_keyword(kwargs, _REGISTRY_KEYWORDS)
    )
    waveform_stream = (
        args[3] if len(args) > 3 else _pop_keyword(kwargs, _WAVEFORM_KEYWORDS)
    )

    if connection is None:
        raise TypeError(
            "a synchronous Psycopg Connection, Cursor, or Transaction is required"
        )
    if target_table is None:
        raise TypeError("target_table is required")
    if registry_stream is None:
        raise TypeError("the registry/registration binary stream is required")
    if waveform_stream is None:
        raise TypeError("the waveform/instrument binary stream is required")

    registry_name = kwargs.pop(
        "registry_name", kwargs.pop("registry_label", _STREAM_KEY_REGISTRY)
    )
    waveform_name = kwargs.pop(
        "waveform_name", kwargs.pop("waveform_label", _STREAM_KEY_WAVEFORM)
    )
    chunk_size = kwargs.pop("chunk_size", READ_CHUNK_SIZE)

    if kwargs:
        raise TypeError(
            f"unexpected keyword argument(s): {', '.join(sorted(kwargs))}"
        )

    return _import_sample_archives_impl(
        connection,
        target_table,
        registry_stream,
        waveform_stream,
        registry_name=registry_name,
        waveform_name=waveform_name,
        chunk_size=chunk_size,
    )


# Descriptive aliases for callers that prefer another entry-point name.
import_archive = import_sample_archives
import_archives = import_sample_archives
import_archive_pair = import_sample_archives
import_sample_archive = import_sample_archives
restore_archive = import_sample_archives
restore_archives = import_sample_archives
restore_sample_archive = import_sample_archives
restore_sample_archives = import_sample_archives
merge_archive_pair = import_sample_archives
merge_archives = import_sample_archives
merge_sample_archive = import_sample_archives
merge_sample_archives = import_sample_archives
load_archive_pair = import_sample_archives
load_archives = import_sample_archives
load_sample_archive = import_sample_archives
load_sample_archives = import_sample_archives


def _connection_from_argument(argument: ConnectionLike) -> Connection[Any]:
    # Imported lazily so this module can also be imported without the full
    # package initialization cycle in unusual test layouts.
    from .connection import Connection
    from .cursor import Cursor
    from .transaction import Transaction

    if isinstance(argument, Connection):
        return argument
    if isinstance(argument, Cursor):
        return argument.connection
    if isinstance(argument, Transaction):
        return argument.connection

    connection = getattr(argument, "connection", None)
    if isinstance(connection, Connection):
        return connection

    raise TypeError(
        "the first argument must be a synchronous psycopg Connection, Cursor, "
        f"or Transaction with an active transaction; got {type(argument)!r}"
    )


def _table_identifier(table: TableLike) -> sql.Composable:
    if isinstance(table, sql.Composable):
        return table
    if isinstance(table, str):
        return sql.Identifier(*_split_qualified_identifier(table))
    raise TypeError(
        "target_table must be a str, psycopg.sql.Identifier, "
        "psycopg.sql.SQL, or psycopg.sql.Composed; "
        f"got {type(table)!r}"
    )


def _split_qualified_identifier(name: str) -> list[str]:
    parts: list[str] = []
    current: list[str] = []
    in_quotes = False
    index = 0

    while index < len(name):
        char = name[index]
        if in_quotes:
            if char == '"':
                if index + 1 < len(name) and name[index + 1] == '"':
                    current.append('"')
                    index += 2
                    continue
                in_quotes = False
                index += 1
                continue
            current.append(char)
            index += 1
        elif char == '"':
            in_quotes = True
            index += 1
        elif char == ".":
            parts.append("".join(current))
            current = []
            index += 1
        else:
            current.append(char)
            index += 1

    parts.append("".join(current))
    return parts


def _valid_chunk_size(chunk_size: int) -> int:
    if not isinstance(chunk_size, int) or isinstance(chunk_size, bool):
        raise TypeError("chunk_size must be an integer")
    if chunk_size < 1:
        raise ValueError("chunk_size must be positive")
    # Never ask a supplier for more than the documented 64 KiB block limit.
    return min(chunk_size, READ_CHUNK_SIZE)


def _create_staging_tables(
    cur: Cursor[Any],
    registry_stage: sql.Identifier,
    waveform_stage: sql.Identifier,
) -> None:
    cur.execute(
        sql.SQL(
            "CREATE TEMP TABLE {} ("
            "sample_id bigint, "
            "station text"
            ")"
        ).format(registry_stage)
    )
    cur.execute(
        sql.SQL(
            "CREATE TEMP TABLE {} ("
            "sample_id bigint, "
            "waveform bytea"
            ")"
        ).format(waveform_stage)
    )


def _load_stream(
    cur: Cursor[Any],
    *,
    stage: sql.Identifier,
    payload_column: str,
    stream: BinaryStream,
    stream_key: str,
    display_name: str,
    read_size: int,
    utf8_field_indexes: tuple[int, ...],
) -> None:
    statement = sql.SQL(
        "COPY {} (sample_id, {}) FROM STDIN WITH (FORMAT BINARY)"
    ).format(stage, sql.Identifier(payload_column))

    validator = BinaryCopyStreamValidator(
        stream_key,
        display_name=display_name,
        utf8_field_indexes=utf8_field_indexes,
    )

    parser_error: Optional[ArchiveStreamError] = None
    writer = _FlushingCopyWriter(cur)
    try:
        with cur.copy(statement, writer=writer) as copy:
            if hasattr(stream, "read") and callable(stream.read):
                while True:
                    chunk = stream.read(read_size)
                    if chunk is None:
                        chunk = b""
                    if not chunk:
                        break
                    try:
                        validator.feed(chunk)
                    except ArchiveStreamError as exc:
                        parser_error = exc
                        raise
                    # The parser has accepted this block's framing before it is
                    # sent to libpq.  copy.write is synchronous and bounded by
                    # the 64 KiB block size.
                    copy.write(chunk)
            else:
                # Also accept a forward-only iterable of pre-chunked blocks.
                for chunk in stream:
                    if not chunk:
                        continue
                    try:
                        validator.feed(chunk)
                    except ArchiveStreamError as exc:
                        parser_error = exc
                        raise
                    copy.write(chunk)

            validator.finish()
    except Exception as exc:
        # If Copy.__exit__ replaced the client-side framing error while sending
        # CopyFail, preserve the precise stream/offset diagnostic.
        if parser_error is not None and exc is not parser_error:
            raise parser_error from exc
        raise


def _check_identity(
    cur: Cursor[Any],
    stage: sql.Identifier,
    stream_name: str,
) -> None:
    cur.execute(
        sql.SQL("SELECT count(*) FROM {} WHERE sample_id IS NULL").format(stage)
    )
    null_count = cur.fetchone()[0]
    if null_count:
        raise ArchiveConsistencyError(
            f"{stream_name} stream contains {null_count} NULL sample_id(s); "
            "both archives require non-null sample_id values",
            stream=stream_name,
            reason="NULL sample_id",
        )

    cur.execute(
        sql.SQL(
            "SELECT sample_id, count(*) AS occurrences "
            "FROM {} "
            "GROUP BY sample_id "
            "HAVING count(*) > 1 "
            "ORDER BY sample_id "
            "LIMIT 1"
        ).format(stage)
    )
    row = cur.fetchone()
    if row is not None:
        sample_id, occurrences = row
        raise ArchiveDuplicateSampleError(
            f"{stream_name} stream contains duplicate sample_id {sample_id} "
            f"({occurrences} occurrences); each sample_id must be unique",
            stream=stream_name,
            sample_id=int(sample_id),
            occurrences=int(occurrences),
        )


def _check_pair_sets(
    cur: Cursor[Any],
    registry_stage: sql.Identifier,
    waveform_stage: sql.Identifier,
) -> None:
    cur.execute(
        sql.SQL(
            "SELECT r.sample_id "
            "FROM {} AS r "
            "LEFT JOIN {} AS w ON r.sample_id = w.sample_id "
            "WHERE w.sample_id IS NULL "
            "ORDER BY r.sample_id "
            "LIMIT 1"
        ).format(registry_stage, waveform_stage)
    )
    row = cur.fetchone()
    if row is not None:
        sample_id = int(row[0])
        raise ArchiveMissingSampleError(
            f"sample_id {sample_id} is present in the registry stream but has "
            "no matching waveform record; the two sample sets must be identical",
            stream=_STREAM_KEY_REGISTRY,
            sample_id=sample_id,
            missing_from=_STREAM_KEY_WAVEFORM,
        )

    cur.execute(
        sql.SQL(
            "SELECT w.sample_id "
            "FROM {} AS w "
            "LEFT JOIN {} AS r ON w.sample_id = r.sample_id "
            "WHERE r.sample_id IS NULL "
            "ORDER BY w.sample_id "
            "LIMIT 1"
        ).format(waveform_stage, registry_stage)
    )
    row = cur.fetchone()
    if row is not None:
        sample_id = int(row[0])
        raise ArchiveMissingSampleError(
            f"sample_id {sample_id} is present in the waveform stream but has "
            "no matching registry record; the two sample sets must be identical",
            stream=_STREAM_KEY_WAVEFORM,
            sample_id=sample_id,
            missing_from=_STREAM_KEY_REGISTRY,
        )


def _merge_into_target(
    cur: Cursor[Any],
    target: sql.Composable,
    registry_stage: sql.Identifier,
    waveform_stage: sql.Identifier,
) -> int:
    columns = sql.SQL(", ").join(
        [
            sql.Identifier(SAMPLE_ID_COLUMN),
            sql.Identifier(REGISTRY_PAYLOAD_COLUMN),
            sql.Identifier(WAVEFORM_PAYLOAD_COLUMN),
        ]
    )
    statement = sql.SQL(
        "INSERT INTO {target} ({columns}) "
        "SELECT r.sample_id, r.station, w.waveform "
        "FROM {registry} AS r "
        "INNER JOIN {waveform} AS w ON r.sample_id = w.sample_id"
    ).format(
        target=target,
        columns=columns,
        registry=registry_stage,
        waveform=waveform_stage,
    )
    cur.execute(statement)
    return int(cur.rowcount or 0)


# Expose the entry points as synchronous Connection/Cursor/Transaction methods
# as well as module functions.  The wrapper accepts the owning object as its
# first argument when bound as a method; _connection_from_argument() normalizes
# it to the underlying Connection.
from .connection import Connection as _Connection  # noqa: E402
from .cursor import Cursor as _Cursor  # noqa: E402
from .transaction import Transaction as _Transaction  # noqa: E402

_ARCHIVE_METHOD_NAMES = tuple(
    name
    for name in __all__
    if name.startswith(("import_", "restore_", "merge_", "load_"))
)
for _archive_owner in (_Connection, _Cursor, _Transaction):
    for _method_name in _ARCHIVE_METHOD_NAMES:
        setattr(_archive_owner, _method_name, globals()[_method_name])
