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

Basic cards from a CSV (or TSV, picked by extension):

```python
class Vocabulary(Deck):
    csv = CSVSource(path="cards/vocab.csv")
    word = csv.Field("Word", pk=PKStrategy.FIELD_VALUE)
    meaning = csv.Field("Meaning")

    class WordToMeaning(Card):
        front = "{{word}}"
        back = "{{meaning}}"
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

## Sync to AnkiWeb

```sh
pip install -e '.[sync]'
ankitron sync out/*.apkg --allow-updates     # prompts, or set ANKIWEB_USERNAME / ANKIWEB_PASSWORD
```

`sync` keeps its own collection (`~/.ankisync/collection.anki2`, separate from the desktop
app) and uses Anki's sync engine: it pulls from AnkiWeb first, imports the decks, then pushes
only what changed, so reviews from your phone are kept. `--allow-updates` lets a rebuilt deck
update existing notes. If the import changes a note type's fields, AnkiWeb needs a full
upload; `sync` stops and says so, and `--full-upload` allows it (your other devices then need
a full download).

## Development

```sh
pytest
ruff check . && ruff format --check .
```
