from __future__ import annotations

import struct
import uuid
from typing import Optional

import pytest

import psycopg
from psycopg.archive_import import (
    ArchiveDuplicateSampleError,
    ArchiveMissingSampleError,
    ArchiveStreamError,
)

_SIGNATURE = b"PGCOPY\n\xff\r\n\0"
_HEADER = _SIGNATURE + struct.pack("!II", 0, 0)
_TRAILER = b"\xff\xff"


class BlockStream:
    """Forward-only stream returning deliberately small, arbitrary blocks."""

    def __init__(self, data: bytes, block_size: int = 3) -> None:
        self.data = data
        self.block_size = block_size
        self.pos = 0

    def read(self, size: int = 64 * 1024) -> bytes:
        if size is None or size < 0:
            size = len(self.data) - self.pos
        n = min(size, self.block_size, len(self.data) - self.pos)
        chunk = self.data[self.pos : self.pos + n]
        self.pos += n
        return chunk


def _binary_row(sample_id: int, payload: Optional[bytes]) -> bytes:
    row = struct.pack("!h", 2)
    row += struct.pack("!i", 8) + struct.pack("!q", sample_id)
    if payload is None:
        row += struct.pack("!i", -1)
    else:
        row += struct.pack("!i", len(payload)) + payload
    return row


def _archive(rows: list[tuple[int, Optional[bytes]]], *, trailer: bool = True) -> bytes:
    return _HEADER + b"".join(_binary_row(sid, payload) for sid, payload in rows) + (
        _TRAILER if trailer else b""
    )


@pytest.fixture
def conn(dsn):  # noqa: F811 - dsn fixture comes from tests.fix_db
    with psycopg.connect(dsn) as connection:
        yield connection


def _unique_table() -> str:
    return f"archive_import_test_{uuid.uuid4().hex[:16]}"


def test_merge_happy_preserves_values_and_uses_connection_method(conn) -> None:
    table = _unique_table()
    registry = _archive(
        [
            (2, b"station-two"),
            (1, None),  # SQL NULL station
        ]
    )
    waveform = _archive(
        [
            (2, b"\x00\x01\x02\xff\x00"),  # zero bytes preserved
            (1, b""),  # empty bytea
        ]
    )

    with conn.transaction():
        conn.execute(
            f"CREATE TABLE {table} ("
            "sample_id bigint PRIMARY KEY, station text, waveform bytea)"
        )
        conn.execute(
            f"INSERT INTO {table} (sample_id, station, waveform) "
            "VALUES (0, 'existing', NULL)"
        )

        count = conn.import_sample_archives(
            table,
            BlockStream(registry, 3),
            BlockStream(waveform, 7),
        )
        assert count == 2

        rows = conn.execute(
            f"SELECT sample_id, station, waveform FROM {table} ORDER BY sample_id"
        ).fetchall()

    def normalized(row):
        return (
            row[0],
            row[1],
            bytes(row[2]) if row[2] is not None else None,
        )

    assert [normalized(row) for row in rows] == [
        (0, "existing", None),
        (1, None, b""),
        (2, "station-two", b"\x00\x01\x02\xff\x00"),
    ]

    conn.execute(f"DROP TABLE {table}")
    conn.commit()


def test_two_empty_archives_return_zero(conn) -> None:
    table = _unique_table()
    empty = _HEADER + _TRAILER

    with conn.transaction():
        conn.execute(
            f"CREATE TABLE {table} ("
            "sample_id bigint PRIMARY KEY, station text, waveform bytea)"
        )
        count = psycopg.import_archives(
            conn,
            table,
            BlockStream(empty, 1),
            BlockStream(empty, 1),
        )
        assert count == 0
        assert conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0

    conn.execute(f"DROP TABLE {table}")
    conn.commit()


def test_corrupt_streams_report_stream_reason_and_offset(conn) -> None:
    table = _unique_table()
    registry = _archive([(1, b"one"), (2, b"two")])
    waveform = _archive([(1, b"wave-one"), (2, b"wave-two")])

    bad_signature = bytearray(registry)
    bad_signature[0] = ord("X")

    bad_field_count = bytearray(registry)
    bad_field_count[20] = 3  # low byte of the int16 field count at offset 19

    bad_length = bytearray(waveform)
    bad_length[21:25] = struct.pack("!i", -2)

    cases = [
        (
            "bad signature",
            bytes(bad_signature),
            waveform,
            "registry",
            0,
            "signature",
        ),
        (
            "field count",
            bytes(bad_field_count),
            waveform,
            "registry",
            19,
            "row has 3 fields",
        ),
        (
            "illegal length",
            registry,
            bytes(bad_length),
            "waveform",
            21,
            "invalid field length -2",
        ),
        (
            "missing registry trailer",
            registry[:-2],
            waveform,
            "registry",
            len(registry) - 2,
            "end marker",
        ),
        (
            "trailing waveform bytes",
            registry,
            waveform + b"extra",
            "waveform",
            len(waveform),
            "after the binary end marker",
        ),
        (
            "truncated waveform field",
            registry,
            waveform[: len(waveform) - 10],  # remove trailer + all 8 payload bytes
            "waveform",
            len(waveform) - 10,
            "truncated field value",
        ),
    ]

    with conn.transaction():
        conn.execute(
            f"CREATE TABLE {table} ("
            "sample_id bigint PRIMARY KEY, station text, waveform bytea)"
        )
        for _name, reg_data, wave_data, stream, offset, fragment in cases:
            with pytest.raises(ArchiveStreamError) as exc_info:
                psycopg.import_sample_archives(
                    conn,
                    table,
                    BlockStream(reg_data, 1),
                    BlockStream(wave_data, 1),
                )
            error = exc_info.value
            assert error.stream == stream
            assert error.offset == offset
            assert fragment in str(error)
            # The savepoint rollback keeps the caller transaction usable.
            assert conn.execute("SELECT 1").fetchone() == (1,)

        assert conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0

    conn.execute(f"DROP TABLE {table}")
    conn.commit()


def test_duplicates_missing_pairs_and_retry_after_failure(conn) -> None:
    table = _unique_table()
    registry = _archive([(1, b"one"), (2, b"two")])
    waveform = _archive([(1, b"wave-one"), (2, b"wave-two")])

    with conn.transaction():
        conn.execute(
            f"CREATE TABLE {table} ("
            "sample_id bigint PRIMARY KEY, station text, waveform bytea)"
        )

        duplicate_registry = _archive([(1, b"first"), (1, b"second")])
        with pytest.raises(ArchiveDuplicateSampleError) as exc_info:
            psycopg.import_sample_archives(
                conn, table, BlockStream(duplicate_registry), BlockStream(waveform)
            )
        assert exc_info.value.stream == "registry"
        assert exc_info.value.sample_id == 1

        missing_waveform = _archive([(1, b"wave-one")])
        with pytest.raises(ArchiveMissingSampleError) as exc_info:
            psycopg.import_sample_archives(
                conn, table, BlockStream(registry), BlockStream(missing_waveform)
            )
        assert exc_info.value.stream == "registry"
        assert exc_info.value.sample_id == 2

        # The same connection and transaction can import a legal pair after the
        # failed attempts.
        count = psycopg.import_sample_archives(
            conn,
            table,
            BlockStream(registry, 13),
            BlockStream(waveform, 17),
        )
        assert count == 2
        assert conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 2

    conn.execute(f"DROP TABLE {table}")
    conn.commit()


def test_target_primary_key_conflict_is_atomic(conn) -> None:
    table = _unique_table()
    registry = _archive([(1, b"one"), (2, b"two")])
    waveform = _archive([(1, b"wave-one"), (2, b"wave-two")])

    with conn.transaction():
        conn.execute(
            f"CREATE TABLE {table} ("
            "sample_id bigint PRIMARY KEY, station text, waveform bytea)"
        )
        conn.execute(
            f"INSERT INTO {table} (sample_id, station, waveform) "
            "VALUES (1, 'existing', NULL)"
        )

        with pytest.raises(psycopg.errors.UniqueViolation):
            psycopg.import_sample_archives(
                conn,
                table,
                BlockStream(registry, 4),
                BlockStream(waveform, 8),
            )

        assert conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 1
        assert conn.execute(
            f"SELECT station FROM {table} WHERE sample_id = 1"
        ).fetchone()[0] == "existing"

    conn.execute(f"DROP TABLE {table}")
    conn.commit()
