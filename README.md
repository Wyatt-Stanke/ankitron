# ankitron

A declarative Python SDK for building Anki decks. A deck is a class: sources supply rows,
fields bind to source keys, and `Card` subclasses are the templates. Note, model and deck IDs
are derived from stable keys, so rebuilding a deck updates notes in place and keeps review
history.

## Install

```sh
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'          # extras: wikipedia, ai, media, maps, charts, preview, sync, all
```

## Build

```sh
ankitron check cards/school/drivers_ed/chapters_1_5.py
ankitron build cards/school/drivers_ed/chapters_1_5.py -o out/
```

Import the `.apkg` from `out/` into Anki.

## Decks

Basic cards from a CSV (`cards/school/spanish/2/5/por_para/grammar.py`):

```python
class PorParaGrammar(Deck):
    csv = CSVSource(path="cards/school/spanish/2/5/por_para/por_para_grammar.csv")
    rule = csv.Field("Rule", pk=PKStrategy.FIELD_VALUE)
    por_or_para = csv.Field("PorOrPara")

    class RuleToAnswer(Card):
        front = "{{rule}}"
        back = "{{por_or_para}}"
```

Cloze cards from notes written inline (`cards/school/drivers_ed/chapters_1_5.py`):

```python
class DriversEd(Deck):
    notes = InlineSource(
        [
            {
                "id": "speed.school",
                "topic": "Speed limits",
                "text": "School zones: {{c1::25}} mph.",
            },
        ]
    )
    note_id = notes.Field("id", pk=PKStrategy.FIELD_VALUE, internal=True)
    topic = notes.Field("topic")
    text = notes.Field("text", kind=FieldKind.CLOZE)

    class Cloze(Card):
        front = "{{topic}}<br>{{cloze:text}}"
        back = "{{topic}}<br>{{cloze:text}}"
```

A card that uses `{{cloze:...}}` makes the deck a Cloze note type (one card per `{{cN::}}`).
A cloze deck has exactly one `Card`, and every note needs at least one deletion; both are
checked at build time.

Other pieces: `WikidataSource` / `WikipediaSource` / `AISource` for fetched data (see
`usstates.py`), `DeckFamily` for one class producing many decks (`{param}` in paths and
names), `Field.derive` / `Field.computed` / `Field.cascade` for derived values,
`Validate` for data checks, and `ProvenanceConfig` to embed where each value came from.

## Development

```sh
pytest
ruff check . && ruff format --check .
```
