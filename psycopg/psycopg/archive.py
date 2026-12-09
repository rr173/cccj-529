"""Public archive-merge entry point for Psycopg.

This module re-exports the synchronous paired COPY BINARY importer implemented
in :mod:`psycopg.archive_import`.
"""

from __future__ import annotations

from .archive_import import (
    ArchiveConsistencyError,
    ArchiveDuplicateSampleError,
    ArchiveImportError,
    ArchiveMissingSampleError,
    ArchiveStreamError,
    BinaryCopyStreamValidator,
    import_archive,
    import_archive_pair,
    import_archives,
    import_sample_archive,
    import_sample_archives,
    load_archive_pair,
    load_archives,
    load_sample_archive,
    load_sample_archives,
    merge_archive_pair,
    merge_archives,
    merge_sample_archive,
    merge_sample_archives,
    restore_archive,
    restore_archives,
    restore_sample_archive,
    restore_sample_archives,
)

__all__ = [
    "ArchiveConsistencyError",
    "ArchiveDuplicateSampleError",
    "ArchiveImportError",
    "ArchiveMissingSampleError",
    "ArchiveStreamError",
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
