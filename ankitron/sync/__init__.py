"""
ankitron.sync — import .apkg files into a local Anki collection and sync it with
AnkiWeb through Anki's own sync engine (pull, import, incremental push).

Requires the ``sync`` extra: ``pip install ankitron[sync]``.
"""

from ankitron.sync.sync import (
    SyncError,
    SyncResult,
    import_apkg,
    open_collection,
    pull,
    push,
    run_sync,
)

__all__ = [
    "SyncError",
    "SyncResult",
    "import_apkg",
    "open_collection",
    "pull",
    "push",
    "run_sync",
]
