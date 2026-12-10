"""
Español 3 Honores: irregular past participles.

Scope (Wyatt, for the Dec 10 test): exactly the twelve verbs on the class
slide "Participio Pasado: Irregulares": abrir, decir, describir, descubrir,
escribir, hacer, morir, poner, resolver, romper, ver, volver.

Test format (Wyatt, Dec 9): given the Spanish infinitive, write the irregular
participle (he uses masculine singular throughout) and the English meaning of
the infinitive. So every card's front is the infinitive, and the deck tests
exactly those two facts per verb.

Card design:
- One fact per card: the participle and the meaning are separate notes, so
  each card asks for one answer.
- A few pattern notes (-olver -> -uelto; describir/descubrir follow escribir
  and cubrir) and one trap note per regular-looking wrong form.

Note ids are stable slugs: editing a note keeps its review history, renaming an
id starts the note over.
"""

from ankitron import Card, Deck, FieldKind, InlineSource, PKStrategy, Tag


def group(tag: str):
    """Return a note builder bound to one group (tag doubles as the id prefix)."""

    def note(slug: str, topic: str, text: str, extra: str = "") -> dict[str, str]:
        return {"id": f"{tag}.{slug}", "group": tag, "topic": topic, "text": text, "extra": extra}

    return note


# The twelve verbs: infinitive, English meaning, participle (masculine singular).
VERBS = [
    ("abrir", "to open", "abierto"),
    ("decir", "to say, to tell", "dicho"),
    ("describir", "to describe", "descrito"),
    ("descubrir", "to discover", "descubierto"),
    ("escribir", "to write", "escrito"),
    ("hacer", "to do, to make", "hecho"),
    ("morir", "to die", "muerto"),
    ("poner", "to put, to place, to set", "puesto"),
    ("resolver", "to resolve, to solve", "resuelto"),
    ("romper", "to break", "roto"),
    ("ver", "to see", "visto"),
    ("volver", "to return, to come back", "vuelto"),
]

VOLVER_NOTE = (
    "The class slide says turn into, which is volverse (se volvió loco). "
    "Volver alone can also mean to turn: volver la cabeza."
)

# -- Meanings: infinitive -> English ----------------------------------------------

mean = group("Significados")
MEANINGS = [
    mean(
        inf, "Significado", f"{inf} = {{{{c1::{english}}}}}", VOLVER_NOTE if inf == "volver" else ""
    )
    for inf, english, _ in VERBS
]

# -- Participles: infinitive -> participle ----------------------------------------

part = group("Participios")
PARTICIPLES = [part(inf, "Participio pasado", f"{inf} → {{{{c1::{pp}}}}}") for inf, _, pp in VERBS]

# -- Patterns -----------------------------------------------------------------------

rule = group("Reglas")
RULES = [
    rule(
        "olver",
        "Patrón",
        "Verbs ending in -olver form the participle in {{c1::-uelto}}.<br>"
        "<i>resolver → resuelto, volver → vuelto</i>",
    ),
    rule(
        "family",
        "Patrón",
        "Describir and descubrir follow the verbs inside them: escribir → escrito, so "
        "describir → {{c1::descrito}}; cubrir → cubierto, so descubrir → "
        "{{c2::descubierto}}.",
    ),
]

# -- Traps --------------------------------------------------------------------------

fix = group("Corregir")
FIX = "Corrige el error"
FIXES = [
    fix(slug, FIX, f"{inf} → <s>{wrong}</s> {{{{c1::{right}}}}}")
    for slug, inf, wrong, right in [
        ("abrido", "abrir", "abrido", "abierto"),
        ("rompido", "romper", "rompido", "roto"),
        ("resolvido", "resolver", "resolvido", "resuelto"),
        ("volvido", "volver", "volvido", "vuelto"),
    ]
]


class Participios(Deck):
    deck_name = "School::Español 3 Honores::Participios irregulares"
    model_name = "ankitron::Cloze with topic (Participios)"

    notes = InlineSource(MEANINGS + PARTICIPLES + RULES + FIXES)

    note_id = notes.Field("id", pk=PKStrategy.FIELD_VALUE, internal=True)
    section = notes.Field("group", internal=True)
    topic = notes.Field("topic")
    text = notes.Field("text", kind=FieldKind.CLOZE, html=True)
    extra = notes.Field("extra", html=True)

    tags = ["participios", "spanish-3", Tag.from_field(section, prefix="Participios")]

    css = """\
.card {
  font-family: Georgia, serif;
  font-size: 24px;
  text-align: center;
  color: #333;
  background: #fffef5;
  padding: 20px;
  line-height: 1.5;
}

.topic {
  font-size: 14px;
  color: #888;
  font-style: italic;
  margin-bottom: 14px;
}

.en {
  font-size: 16px;
  color: #666;
  margin-top: 8px;
}

.cloze {
  font-weight: bold;
  color: #b3401d;
}

.extra {
  font-size: 15px;
  color: #777;
  margin-top: 14px;
  border-top: 1px dashed #ccc;
  padding-top: 10px;
}

.nightMode .card, .card.nightMode { color: #ddd; background: #222; }
.nightMode .en { color: #aaa; }
.nightMode .cloze { color: #f08a5d; }
"""

    class Cloze(Card):
        front = '<div class="topic">{{topic}}</div>{{cloze:text}}'
        back = (
            '<div class="topic">{{topic}}</div>{{cloze:text}}'
            '{{#extra}}<div class="extra">{{extra}}</div>{{/extra}}'
        )
