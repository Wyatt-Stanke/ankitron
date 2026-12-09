"""
Español 3 Honores: irregular past participles used as adjectives.

Scope (Wyatt, for the Dec 10 quiz): exactly the twelve verbs on the class
slide "Participio Pasado: Irregulares": abrir, decir, describir, descubrir,
escribir, hacer, morir, poner, resolver, romper, ver, volver. For each verb:
what the infinitive means (both directions), its participle, and the
participle agreeing as an adjective (-o/-a/-os/-as).

Card design:
- One fact per card. The meaning note has two deletions, one per direction,
  so its two cards are siblings and get buried apart.
- Agreement is tested in context: a short sentence, the infinitive in
  brackets, an English cue, and the participle hidden. The twelve sentences
  split evenly across -o, -a, -os and -as.
- Each trap has its own note: regular-looking forms (abrido, rompido,
  resolvido) and a participle that doesn't agree.

Note ids are stable slugs: editing a note keeps its review history, renaming an
id starts the note over.
"""

from ankitron import Card, Deck, FieldKind, InlineSource, PKStrategy, Tag


def group(tag: str):
    """Return a note builder bound to one group (tag doubles as the id prefix)."""

    def note(slug: str, topic: str, text: str, extra: str = "") -> dict[str, str]:
        return {"id": f"{tag}.{slug}", "group": tag, "topic": topic, "text": text, "extra": extra}

    return note


def en(cue: str) -> str:
    """The English cue shown under a Spanish sentence."""
    return f'<div class="en">{cue}</div>'


# The twelve verbs: infinitive, meaning, cloze hint for English -> Spanish (only
# where another common verb fits the English), participle, adjective meaning.
VERBS = [
    ("abrir", "to open", "", "abierto", "open, opened"),
    ("decir", "to say, to tell", "", "dicho", "said, told"),
    ("describir", "to describe", "", "descrito", "described"),
    ("descubrir", "to discover", "", "descubierto", "discovered"),
    ("escribir", "to write", "", "escrito", "written"),
    ("hacer", "to do, to make", "", "hecho", "done, made"),
    ("morir", "to die", "", "muerto", "dead"),
    ("poner", "to put, to place, to set", "", "puesto", "put, placed, set"),
    ("resolver", "to resolve, to solve", "", "resuelto", "resolved, solved"),
    ("romper", "to break", "r…", "roto", "broken"),
    ("ver", "to see", "", "visto", "seen"),
    ("volver", "to return, to come back", "v…", "vuelto", "returned; turned"),
]

VOLVER_NOTE = (
    "Volver also means to turn (over, around): volver la cabeza. "
    "To turn into is volverse: se volvió loco."
)

# -- Meanings ---------------------------------------------------------------------

mean = group("Significados")
MEANINGS = [
    mean(
        inf,
        "Significado",
        f"{{{{c2::{inf}{'::' + hint if hint else ''}}}}} = {{{{c1::{english}}}}}",
        VOLVER_NOTE if inf == "volver" else "",
    )
    for inf, english, hint, _, _ in VERBS
]

# -- Participles ------------------------------------------------------------------

part = group("Participios")
PARTICIPLES = [
    part(
        inf,
        "Participio pasado",
        f"{inf} → {{{{c1::{pp}}}}}",
        f"{pp[:-1]}o/a/os/as · {adj}",
    )
    for inf, _, _, pp, adj in VERBS
]

# -- Agreement in context ---------------------------------------------------------

agree = group("Concordancia")
AGR = "Participio como adjetivo"
AGREEMENT = [
    # -a
    agree("abrir", AGR, "La puerta está {{c1::abierta}}. (abrir)" + en("The door is open.")),
    agree(
        "escribir",
        AGR,
        "La carta está {{c1::escrita}} en español. (escribir)"
        + en("The letter is written in Spanish."),
    ),
    agree("poner", AGR, "La mesa está {{c1::puesta}}. (poner)" + en("The table is set.")),
    # -o
    agree("morir", AGR, "El pez está {{c1::muerto}}. (morir)" + en("The fish is dead.")),
    agree(
        "descubrir",
        AGR,
        "Es un planeta {{c1::descubierto}} en 2020. (descubrir)"
        + en("It's a planet discovered in 2020."),
    ),
    agree(
        "ver",
        AGR,
        "Fue el partido más {{c1::visto}} del año. (ver)"
        + en("It was the most watched game of the year."),
    ),
    # -os
    agree(
        "describir",
        AGR,
        "Los lugares {{c1::descritos}} en el libro son reales. (describir)"
        + en("The places described in the book are real."),
    ),
    agree(
        "resolver",
        AGR,
        "Los problemas ya están {{c1::resueltos}}. (resolver)"
        + en("The problems are already solved."),
    ),
    agree("romper", AGR, "Los platos están {{c1::rotos}}. (romper)" + en("The plates are broken.")),
    # -as
    agree(
        "decir",
        AGR,
        "Las palabras {{c1::dichas}} en la reunión fueron importantes. (decir)"
        + en("The words said at the meeting were important."),
    ),
    agree("hacer", AGR, "Las camas están {{c1::hechas}}. (hacer)" + en("The beds are made.")),
    agree(
        "volver",
        AGR,
        "Las sillas están {{c1::vueltas}} hacia la pizarra. (volver)"
        + en("The chairs are turned toward the board."),
        "Here volver is to turn.",
    ),
]

# -- Rules ------------------------------------------------------------------------

rule = group("Reglas")
RULES = [
    rule(
        "regular",
        "Participio regular",
        "Regular past participles: -ar → {{c1::-ado}}, -er/-ir → {{c2::-ido}}.<br>"
        "<i>hablar → hablado, comer → comido</i>",
        "The twelve verbs in this deck don't follow this.",
    ),
    rule(
        "agreement",
        "Participio como adjetivo",
        "Used as an adjective, the past participle agrees with its noun in "
        "{{c1::gender and number}}.<br><i>la puerta abierta, los platos rotos</i>",
    ),
    rule(
        "estar",
        "Participio como adjetivo",
        "Estar + past participle describes {{c1::a state or condition}}, the result of an "
        "action.<br><i>La tienda está cerrada.</i>",
    ),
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

# -- Traps ------------------------------------------------------------------------

fix = group("Corregir")
FIX = "Corrige el error"
FIXES = [
    fix("abrido", FIX, "<s>La ventana está abrida.</s><br>{{c1::La ventana está abierta.}}"),
    fix("rompido", FIX, "<s>El vaso está rompido.</s><br>{{c1::El vaso está roto.}}"),
    fix(
        "resolvido",
        FIX,
        "<s>El misterio está resolvido.</s><br>{{c1::El misterio está resuelto.}}",
    ),
    fix(
        "agreement",
        FIX,
        "<s>Las ventanas están abierto.</s><br>{{c1::Las ventanas están abiertas.}}",
        "The participle agrees with ventanas: feminine plural.",
    ),
    fix(
        "hecho-agreement",
        FIX,
        "<s>La tarea está hecho.</s><br>{{c1::La tarea está hecha.}}",
        "The participle agrees with tarea: feminine singular.",
    ),
]


class Participios(Deck):
    deck_name = "School::Español 3 Honores::Participios irregulares"
    model_name = "ankitron::Cloze with topic (Participios)"

    notes = InlineSource(MEANINGS + PARTICIPLES + AGREEMENT + RULES + FIXES)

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
