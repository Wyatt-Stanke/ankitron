"""End-to-end sync tests against Anki's bundled sync server (no AnkiWeb account needed)."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time

import pytest

pytest.importorskip("anki")

from ankitron import Card, Deck, FieldKind, InlineSource, PKStrategy
from ankitron.sync.sync import (
    SyncResult,
    import_apkg,
    open_collection,
    pull,
    push,
    run_sync,
)

USER, PASSWORD = "user", "pass"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def server(tmp_path):
    port = _free_port()
    env = {
        **os.environ,
        "SYNC_USER1": f"{USER}:{PASSWORD}",
        "SYNC_BASE": str(tmp_path / "server"),
        "SYNC_HOST": "127.0.0.1",
        "SYNC_PORT": str(port),
    }
    proc = subprocess.Popen(
        [sys.executable, "-m", "anki.syncserver"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                break
        time.sleep(0.1)
    else:
        proc.kill()
        pytest.fail("sync server did not start")
    yield f"http://127.0.0.1:{port}/"
    proc.kill()
    proc.wait()


def _deck_apkg(tmp_path, name: str, rows: list[dict]) -> str:
    src = InlineSource(rows)

    class SyncDeck(Deck):
        deck_name = "Test::Sync"
        notes = src
        note_id = src.Field("id", pk=PKStrategy.FIELD_VALUE, internal=True)
        text = src.Field("text", kind=FieldKind.CLOZE)

        class Cloze(Card):
            front = "{{cloze:text}}"
            back = "{{cloze:text}}"

    deck = SyncDeck()
    deck.fetch()
    out = str(tmp_path / name)
    deck.export(out)
    return out


class Phone:
    """Another device syncing the same AnkiWeb account."""

    def __init__(self, path, endpoint):
        self.col = open_collection(path)
        self.auth = self.col.sync_login(USER, PASSWORD, endpoint)

    def sync(self):
        res = SyncResult()
        pull(self.col, self.auth, res)
        return res.pull_action

    def review_first_card(self) -> int:
        cid = self.col.find_cards("deck:Test::Sync")[0]
        card = self.col.get_card(cid)
        card.start_timer()
        self.col.sched.answerCard(card, 3)
        return cid

    def close(self):
        self.col.close()


def test_import_merges_with_reviews_from_another_device(tmp_path, server):
    staging = str(tmp_path / "staging" / "collection.anki2")
    v1 = _deck_apkg(tmp_path, "v1.apkg", [{"id": "a", "text": "A {{c1::1}}"}])

    # First run against an empty AnkiWeb: nothing to pull, push is a full upload.
    first = run_sync([v1], USER, PASSWORD, collection_path=staging, endpoint=server)
    assert first.notes_added == 1
    assert first.pull_action in ("synced", "remote empty")
    assert first.sync_action == "full upload"

    phone = Phone(tmp_path / "phone" / "collection.anki2", server)
    assert phone.sync() == "full download"
    reviewed = phone.review_first_card()
    phone.sync()

    # Rebuilt deck: one note edited, one added.
    time.sleep(1.1)  # genanki stamps notes with whole-second mtimes
    v2 = _deck_apkg(
        tmp_path,
        "v2.apkg",
        [{"id": "a", "text": "A edited {{c1::1}}"}, {"id": "b", "text": "B {{c1::2}}"}],
    )
    second = run_sync(
        [v2], USER, PASSWORD, collection_path=staging, endpoint=server, allow_updates=True
    )
    assert (second.notes_added, second.notes_updated) == (1, 1)
    assert second.pull_action == "synced"
    assert second.sync_action == "synced"

    phone.sync()
    texts = sorted(phone.col.get_note(n)["text"] for n in phone.col.find_notes(""))
    assert texts == ["A edited {{c1::1}}", "B {{c1::2}}"]
    assert phone.col.get_card(reviewed).reps == 1  # the phone's review survived
    phone.close()


def test_review_made_between_pull_and_push_is_kept(tmp_path, server):
    staging_path = str(tmp_path / "staging" / "collection.anki2")
    v1 = _deck_apkg(tmp_path, "v1.apkg", [{"id": "a", "text": "A {{c1::1}}"}])
    run_sync([v1], USER, PASSWORD, collection_path=staging_path, endpoint=server)

    phone = Phone(tmp_path / "phone" / "collection.anki2", server)
    phone.sync()

    # A CI run pulls, then the phone reviews and syncs before the run pushes.
    staging = open_collection(staging_path)
    auth = staging.sync_login(USER, PASSWORD, server)
    res = SyncResult()
    pull(staging, auth, res)
    reviewed = phone.review_first_card()
    phone.sync()
    v2 = _deck_apkg(tmp_path, "v2.apkg", [{"id": "b", "text": "B {{c1::2}}"}])
    import_apkg(staging, v2)
    push(staging, auth, res)
    staging.close()

    phone.sync()
    assert phone.col.note_count() == 2
    assert phone.col.get_card(reviewed).reps == 1
    phone.close()
