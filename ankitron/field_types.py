"""Enums describing fields. Kept separate from ``deck`` to avoid an import cycle
with ``deck_fetch_pipeline``."""

from __future__ import annotations

from enum import Enum


class FieldKind(Enum):
    """Declares the type of content a field contains."""

    TEXT = "text"
    IMAGE = "image"
    AUDIO = "audio"
    CLOZE = "cloze"


class PKStrategy(Enum):
    """Controls how the primary key value is derived for note ID generation."""

    FIELD_VALUE = "field_value"
    SOURCE_ID = "source_id"


class FieldRule(Enum):
    """Per-field expectation about data completeness."""

    REQUIRED = "required"  # fetch() raises error if missing
    EXPECTED = "expected"  # fetch() logs warning if missing
    OPTIONAL = "optional"  # Missing values are expected and normal
