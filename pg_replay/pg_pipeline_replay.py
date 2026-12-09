#!/usr/bin/env python3 -I
"""Standalone entry point: replay a PostgreSQL pipeline recording.

Run with:  python3 -I pg_pipeline_replay.py [--json] [recording.jsonl]

The recording argument may be '-' or omitted to read from stdin.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pg_replay.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
