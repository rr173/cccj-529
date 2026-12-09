"""Command line entry point for the pipeline recording replayer."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from .recording import RecordingError, load_messages
from .replay import replay
from .report import render_json, render_text
from .wire import WireError

_EXIT_OK = 0
_EXIT_USAGE = 2
_EXIT_FATAL = 3


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pg-pipeline-replay",
        description=(
            "Reconstruct per-query execution results of a psycopg-style "
            "PostgreSQL extended-query pipeline session from a bidirectional "
            "protocol message recording."
        ),
    )
    parser.add_argument(
        "recording",
        nargs="?",
        default="-",
        help="path to the recording (JSONL or JSON array); '-' for stdin",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="emit a machine-readable JSON report instead of text",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.recording == "-":
            text = sys.stdin.read()
        else:
            with open(args.recording, "r", encoding="utf-8") as fh:
                text = fh.read()
        messages = load_messages(text)
    except (OSError, RecordingError) as exc:
        print(f"fatal: cannot read recording: {exc}", file=sys.stderr)
        return _EXIT_USAGE

    try:
        session = replay(messages)
    except WireError as exc:
        print(f"fatal: protocol control corruption: {exc}", file=sys.stderr)
        return _EXIT_FATAL

    rendered = render_json(session) if args.json else render_text(session)
    sys.stdout.write(rendered)
    return _EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main())
