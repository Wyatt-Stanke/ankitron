"""Import .apkg files into a local Anki collection and sync it with AnkiWeb.

Uses Anki's own sync engine (the one the desktop app uses), so a run is:

1. **Pull**: a normal sync brings the local collection up to date with AnkiWeb,
   including reviews done on other devices. If the local copy is new or has
   diverged, it is replaced by a full download. The local collection is only a
   staging copy, so nothing of value is lost by that.
2. **Import** the .apkg files.
3. **Push**: a normal (incremental) sync sends only what changed, so reviews made
   elsewhere are merged rather than overwritten.

A full *upload* (replacing AnkiWeb with the local copy) happens only when AnkiWeb is
empty, or when the push needs a full sync and ``--full-upload`` was passed.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from anki.collection import Collection
from anki.import_export_pb2 import (
    IMPORT_ANKI_PACKAGE_UPDATE_CONDITION_IF_NEWER,
    IMPORT_ANKI_PACKAGE_UPDATE_CONDITION_NEVER,
    ImportAnkiPackageOptions,
    ImportAnkiPackageRequest,
)
from anki.sync_pb2 import SyncCollectionResponse

if TYPE_CHECKING:
    from anki.import_export_pb2 import ImportResponse
    from anki.sync_pb2 import SyncAuth

DEFAULT_COLLECTION_DIR = Path.home() / ".ankisync"
DEFAULT_COLLECTION_PATH = DEFAULT_COLLECTION_DIR / "collection.anki2"

_Required = SyncCollectionResponse.ChangesRequired
NO_CHANGES = _Required.NO_CHANGES
NORMAL_SYNC = _Required.NORMAL_SYNC
FULL_SYNC = _Required.FULL_SYNC
FULL_DOWNLOAD = _Required.FULL_DOWNLOAD
FULL_UPLOAD = _Required.FULL_UPLOAD


class SyncError(Exception):
    """A sync step that needs a person's decision (e.g. a full upload)."""


@dataclass
class SyncResult:
    imported_files: list[str] = field(default_factory=list)
    notes_added: int = 0
    notes_updated: int = 0
    notes_duplicate: int = 0
    pull_action: str = ""
    sync_action: str = ""
    server_message: str = ""
    dry_run: bool = False


def open_collection(path: str | Path | None = None) -> Collection:
    """Open or create a local Anki collection at the given path."""
    col_path = Path(path) if path else DEFAULT_COLLECTION_PATH
    col_path.parent.mkdir(parents=True, exist_ok=True)
    return Collection(str(col_path))


def import_apkg(
    col: Collection | None,
    apkg_path: str,
    *,
    dry_run: bool = False,
    allow_updates: bool = False,
) -> ImportResponse.Log | None:
    """Import an .apkg file into the collection.

    By default notes are never updated (add-only). With ``allow_updates``, notes
    already in the collection (same GUID) are updated when the package is newer.
    ankitron's GUIDs are stable, so a rebuilt deck updates in place.
    """
    abs_path = os.path.abspath(apkg_path)
    if not os.path.isfile(abs_path):
        raise FileNotFoundError(f"File not found: {abs_path}")
    if dry_run or col is None:
        print(f"  [dry-run] Would import: {apkg_path}")
        return None

    update_condition = (
        IMPORT_ANKI_PACKAGE_UPDATE_CONDITION_IF_NEWER
        if allow_updates
        else IMPORT_ANKI_PACKAGE_UPDATE_CONDITION_NEVER
    )
    options = ImportAnkiPackageOptions(
        merge_notetypes=True,
        update_notes=update_condition,
        update_notetypes=update_condition,
        with_scheduling=True,
        with_deck_configs=True,
    )
    response = col.import_anki_package(
        ImportAnkiPackageRequest(package_path=abs_path, options=options)
    )
    return response.log


def _full_sync(col: Collection, auth: SyncAuth, server_usn: int, *, upload: bool) -> None:
    """Replace one side with the other, then reopen the collection."""
    col.close_for_full_sync()
    try:
        col.full_upload_or_download(auth=auth, server_usn=server_usn, upload=upload)
    finally:
        col.reopen(after_full_sync=True)


def _sync_once(col: Collection, auth: SyncAuth, result: SyncResult) -> tuple[int, int]:
    """Run one normal sync. Returns (what is still required, server media usn)."""
    out = col.sync_collection(auth, sync_media=False)
    if out.new_endpoint:
        auth.endpoint = out.new_endpoint
    if out.server_message:
        result.server_message = out.server_message
        print(f"  Server message: {out.server_message}")
    return out.required, out.server_media_usn


def pull(
    col: Collection, auth: SyncAuth, result: SyncResult, *, force_full_download: bool = False
) -> None:
    """Bring the local collection up to date with AnkiWeb before importing."""
    required, server_usn = _sync_once(col, auth, result)

    if force_full_download or required in (FULL_SYNC, FULL_DOWNLOAD):
        print("  Downloading collection from AnkiWeb (replacing the local copy)...")
        _full_sync(col, auth, server_usn, upload=False)
        result.pull_action = "full download"
    elif required == FULL_UPLOAD:
        result.pull_action = "remote empty"  # nothing to pull
    else:
        # sync_collection already ran the normal sync; NO_CHANGES/NORMAL_SYNC both
        # mean the local copy is now up to date.
        result.pull_action = "synced"
    print(f"  Pull: {result.pull_action}")


def push(
    col: Collection, auth: SyncAuth, result: SyncResult, *, force_full_upload: bool = False
) -> None:
    """Send local changes to AnkiWeb, incrementally unless a full upload is allowed."""
    required, server_usn = _sync_once(col, auth, result)

    if required in (NO_CHANGES, NORMAL_SYNC):
        result.sync_action = "synced"  # sync_collection already sent the changes
    elif required == FULL_UPLOAD or force_full_upload:
        # FULL_UPLOAD means AnkiWeb is empty, so uploading loses nothing.
        print("  Uploading the whole collection to AnkiWeb...")
        _full_sync(col, auth, server_usn, upload=True)
        result.sync_action = "full upload"
    else:
        raise SyncError(
            "AnkiWeb needs a full sync after the import (for example, a note type's fields "
            "changed). A full upload would replace AnkiWeb with this copy and drop reviews "
            "made elsewhere since the pull. Re-run with --full-upload to allow it."
        )
    print(f"  Push: {result.sync_action}")


def run_sync(
    apkg_files: list[str],
    username: str,
    password: str,
    *,
    collection_path: str | None = None,
    endpoint: str | None = None,
    dry_run: bool = False,
    force_full_upload: bool = False,
    force_full_download: bool = False,
    allow_updates: bool = False,
) -> SyncResult:
    """Pull from AnkiWeb, import ``apkg_files``, push back to AnkiWeb."""
    result = SyncResult(dry_run=dry_run)

    if dry_run:
        for apkg_path in apkg_files:
            import_apkg(None, apkg_path, dry_run=True)
            result.imported_files.append(apkg_path)
        print("[dry-run] Would pull from AnkiWeb, import, then push (no login made)")
        result.sync_action = "dry-run (skipped)"
        return result

    print(f"Opening collection at {collection_path or DEFAULT_COLLECTION_PATH}...")
    col = open_collection(collection_path)
    try:
        print("Logging in to AnkiWeb...")
        auth = col.sync_login(username, password, endpoint)

        print("\nPulling from AnkiWeb...")
        pull(col, auth, result, force_full_download=force_full_download)

        for apkg_path in apkg_files:
            print(f"\nImporting {apkg_path}...")
            log = import_apkg(col, apkg_path, allow_updates=allow_updates)
            result.imported_files.append(apkg_path)
            if log is not None:
                result.notes_added += len(log.new)
                result.notes_updated += len(log.updated)
                result.notes_duplicate += len(log.duplicate)
                print(
                    f"  Added: {len(log.new)}, Updated: {len(log.updated)}, "
                    f"Unchanged/skipped: {len(log.duplicate)}"
                )

        print(f"\nCollection: {col.note_count()} notes, {col.card_count()} cards")
        print("\nPushing to AnkiWeb...")
        push(col, auth, result, force_full_upload=force_full_upload)
    finally:
        if col.db:
            col.close()

    return result
