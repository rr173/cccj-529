"""Load a recorded protocol session into ordered :class:`Message` objects.

Accepted input encodings (UTF-8):

* JSON Lines, one message per line; blank lines and ``#`` comments ignored;
* a single JSON array of message objects.

Each message object may use either of these shapes::

    {"direction": "client", "message": "50000000..."}   # hex, full frame
    {"dir": "S", "data": "<base64>"}

Direction keys accept ``client``/``server`` (also ``C``/``S``,
``frontend``/``backend``).  The encoded bytes are the *complete* PostgreSQL
message including the type byte and the 4-byte length, which makes the
declared length independently checkable.
"""

from __future__ import annotations

import base64
import binascii
import json
from collections.abc import Iterator
from dataclasses import dataclass

from .wire import Message

_DIRECTION_ALIASES = {
    "c": "C",
    "client": "C",
    "frontend": "C",
    "fe": "C",
    "->": "C",
    "s": "S",
    "server": "S",
    "backend": "S",
    "be": "S",
    "<-": "S",
}

_DATA_KEYS = ("message", "data", "bytes", "frame", "payload", "hex", "b64", "base64")
_DIR_KEYS = ("direction", "dir", "from", "side", "origin")


class RecordingError(Exception):
    """The recording file itself cannot be read or framed."""


@dataclass
class _Raw:
    direction: str
    frame: bytes


def _decode_frame(obj: object, lineno: int) -> _Raw:
    if not isinstance(obj, dict):
        raise RecordingError(f"line {lineno}: message entry must be a JSON object")

    direction = None
    for key in _DIR_KEYS:
        if key in obj:
            raw_dir = obj[key]
            if not isinstance(raw_dir, str):
                raise RecordingError(f"line {lineno}: direction must be a string")
            direction = _DIRECTION_ALIASES.get(raw_dir.strip().lower())
            break
    if direction is None:
        raise RecordingError(
            f"line {lineno}: missing or unknown direction "
            f"(expected client/server, got {obj!r})"
        )

    encoded = None
    for key in _DATA_KEYS:
        if key in obj:
            encoded = obj[key]
            break
    if not isinstance(encoded, str):
        raise RecordingError(f"line {lineno}: missing message bytes (hex or base64)")

    text = encoded.strip()
    frame: bytes | None = None
    try:
        frame = bytes.fromhex(text)
    except ValueError:
        try:
            frame = base64.b64decode(text, validate=True)
        except (binascii.Error, ValueError):
            raise RecordingError(
                f"line {lineno}: message bytes are neither valid hex nor base64"
            ) from None

    if len(frame) < 5:
        raise RecordingError(
            f"line {lineno}: frame is {len(frame)} byte(s), "
            "a full message needs at least type byte + 4-byte length"
        )
    declared = int.from_bytes(frame[1:5], "big")
    if declared != len(frame) - 1:
        raise RecordingError(
            f"line {lineno}: declared message length {declared} does not match "
            f"observed {len(frame) - 1} byte(s)"
        )
    return _Raw(direction, frame)


def iter_records(text: str) -> Iterator[_Raw]:
    stripped = text.lstrip()
    if stripped.startswith("["):
        try:
            arr = json.loads(text)
        except json.JSONDecodeError as exc:
            raise RecordingError(f"invalid JSON array: {exc}") from exc
        if not isinstance(arr, list):
            raise RecordingError("top-level JSON value must be an array of messages")
        for i, obj in enumerate(arr, 1):
            yield _decode_frame(obj, i)
        return

    for lineno, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            raise RecordingError(f"line {lineno}: invalid JSON: {exc}") from exc
        yield _decode_frame(obj, lineno)


def load_messages(text: str) -> list[Message]:
    messages: list[Message] = []
    for seq, raw in enumerate(iter_records(text), 1):
        type_byte = raw.frame[0]
        payload = raw.frame[5:]
        messages.append(Message(seq, raw.direction, type_byte, payload))
    if not messages:
        raise RecordingError("recording contains no messages")
    return messages
