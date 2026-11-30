"""
InlineSource — rows declared directly in Python.

For decks whose content is hand-written (class notes, study material) rather
than pulled from a dataset, keeping the notes next to the deck definition is
easier to read and review than a separate CSV.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from ankitron.deck import Field


class InlineSource:
    """A data source backed by a list of mappings (one per note).

    Example::

        notes = InlineSource([
            {"id": "speed.school", "text": "School zone limit: {{c1::25}} mph"},
        ])
        note_id = notes.Field("id", pk=PKStrategy.FIELD_VALUE, internal=True)
        text = notes.Field("text", kind=FieldKind.CLOZE)

    Values are converted with ``str()``; ``None`` and missing keys become ``""``.
    Keys that no field asks for are an error, so a typo in a row is caught at
    build time instead of silently dropping content.
    """

    def __init__(self, rows: Iterable[Mapping[str, Any]], *, strict: bool = True) -> None:
        self._rows = [dict(r) for r in rows]
        self._strict = strict

    def Field(self, key: str, **kwargs: Any) -> Field:
        """Create a Field bound to ``key`` in every row."""
        from ankitron.deck import Field as DeckField

        fld = DeckField(**kwargs)
        fld._source = self
        fld._source_key = key
        return fld

    def fetch(
        self,
        fields: list[tuple[str, Field]],
        cache: Any | None = None,
        refresh: bool = False,
    ) -> list[dict[str, str]]:
        """Return one dict per row, keyed by deck field attribute name."""
        key_to_attr = {(fld._source_key or attr): attr for attr, fld in fields}

        if self._strict:
            known = set(key_to_attr)
            for idx, row in enumerate(self._rows):
                unknown = set(row) - known
                if unknown:
                    raise KeyError(
                        f"InlineSource row {idx}: unknown key(s) {sorted(unknown)}; "
                        f"fields are bound to {sorted(known)}."
                    )

        result: list[dict[str, str]] = []
        for row in self._rows:
            out: dict[str, str] = {}
            for key, attr in key_to_attr.items():
                val = row.get(key)
                out[attr] = "" if val is None else str(val)
            result.append(out)
        return result
