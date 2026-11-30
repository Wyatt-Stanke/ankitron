from __future__ import annotations

import sqlite3
import zipfile

import pytest

from ankitron import (
    Card,
    Deck,
    FieldKind,
    InlineSource,
    PKStrategy,
    ProvenanceConfig,
)
from ankitron.deck import card_is_cloze, template_field_refs
from ankitron.export import build_genanki_model


def _read_collection(apkg, tmp_path):
    with zipfile.ZipFile(apkg) as zf:
        zf.extract("collection.anki2", tmp_path)
    return sqlite3.connect(tmp_path / "collection.anki2")


# -- template parsing ---------------------------------------------------------


def test_template_field_refs_sees_filters_and_sections():
    refs = template_field_refs(
        "{{FrontSide}}<hr>{{cloze:text}} {{hint:notes}} {{#extra}}{{extra}}{{/extra}} {{! note}}"
    )
    assert refs == [
        ("text", ("cloze",)),
        ("notes", ("hint",)),
        ("extra", ()),
        ("extra", ()),
        ("extra", ()),
    ]


def test_card_is_cloze():
    class C(Card):
        front = "{{cloze:text}}"
        back = "{{cloze:text}}"

    class B(Card):
        front = "{{q}}"
        back = "{{a}}"

    assert card_is_cloze(C)
    assert not card_is_cloze(B)


# -- definition-time validation ----------------------------------------------


def test_unknown_field_in_cloze_filter_is_rejected():
    src = InlineSource([])
    with pytest.raises(TypeError, match="no field named 'txt'"):

        class Bad(Deck):
            notes = src
            text = src.Field("text", pk=PKStrategy.FIELD_VALUE)

            class C(Card):
                front = "{{cloze:txt}}"
                back = "{{cloze:txt}}"


def test_cloze_deck_with_two_cards_is_rejected():
    src = InlineSource([])
    with pytest.raises(TypeError, match="exactly one Card subclass"):

        class Bad(Deck):
            notes = src
            text = src.Field("text", pk=PKStrategy.FIELD_VALUE)

            class C(Card):
                front = "{{cloze:text}}"
                back = "{{cloze:text}}"

            class D(Card):
                front = "{{text}}"
                back = "{{text}}"


def test_cloze_kind_without_cloze_template_is_rejected():
    src = InlineSource([])
    with pytest.raises(TypeError, match=r"FieldKind\.CLOZE"):

        class Bad(Deck):
            notes = src
            text = src.Field("text", pk=PKStrategy.FIELD_VALUE, kind=FieldKind.CLOZE)

            class C(Card):
                front = "{{text}}"
                back = "{{text}}"


# -- InlineSource -------------------------------------------------------------


def test_inline_source_maps_keys_and_rejects_typos():
    src = InlineSource([{"id": "a", "text": 5, "extra": None}])
    fields = [("note_id", src.Field("id")), ("text", src.Field("text")), ("x", src.Field("extra"))]
    assert src.fetch(fields) == [{"note_id": "a", "text": "5", "x": ""}]

    typo = InlineSource([{"id": "a", "txet": "oops"}])
    with pytest.raises(KeyError, match="txet"):
        typo.fetch([("note_id", typo.Field("id"))])


# -- export -------------------------------------------------------------------


def _make_cloze_deck(rows):
    src = InlineSource(rows)

    class ClozeDeck(Deck):
        deck_name = "Test::Cloze"
        notes = src
        note_id = src.Field("id", pk=PKStrategy.FIELD_VALUE, internal=True)
        text = src.Field("text", kind=FieldKind.CLOZE)
        extra = src.Field("extra")

        class Cloze(Card):
            front = "{{cloze:text}}"
            back = "{{cloze:text}}{{#extra}}<br>{{extra}}{{/extra}}"

    return ClozeDeck


def test_cloze_export_makes_one_card_per_deletion(tmp_path):
    deck_cls = _make_cloze_deck(
        [
            {"id": "one", "text": "Limit: {{c1::25}} mph"},
            {"id": "two", "text": "{{c1::Fine}} of {{c2::$50}}", "extra": "x"},
        ]
    )
    deck = deck_cls()
    deck.fetch()
    out = tmp_path / "c.apkg"
    deck.export(str(out))

    db = _read_collection(out, tmp_path)
    assert db.execute("select count(*) from notes").fetchone()[0] == 2
    assert db.execute("select count(*) from cards").fetchone()[0] == 3
    assert build_genanki_model(deck_cls).model_type == 1  # genanki.Model.CLOZE


def test_cloze_export_rejects_note_without_deletion(tmp_path):
    deck_cls = _make_cloze_deck([{"id": "bad", "text": "no cloze here"}])
    deck = deck_cls()
    deck.fetch()
    with pytest.raises(RuntimeError, match="no cloze deletion"):
        deck.export(str(tmp_path / "c.apkg"))


def test_building_model_twice_does_not_stack_provenance():
    src = InlineSource([])

    class ProvDeck(Deck):
        provenance = ProvenanceConfig(enabled=True)
        notes = src
        q = src.Field("q", pk=PKStrategy.FIELD_VALUE)
        a = src.Field("a")

        class Basic(Card):
            front = "{{q}}"
            back = "{{a}}"

    first = build_genanki_model(ProvDeck).templates[0]["afmt"]
    second = build_genanki_model(ProvDeck).templates[0]["afmt"]
    assert first == second
    assert ProvDeck.Basic.back == "{{a}}"
