"""
Español 3 Honores: nosotros/as commands (Senderos, Lección 2, 2.2, p. 70).

Scope (Wyatt, for the Dec 7 quiz): nosotros commands only, following the
textbook page, plus his own list (ser, ir, estar, saber, dar, ver, dormirse) in
nosotros form and how reflexive pronouns work in them. Examples are the page's
own where it has one.

Card design:
- One fact per card. A note with one deletion is one card; no deletion hides a
  list.
- Production: the front gives the verb or an English cue, and the deletion is
  the Spanish command inside a short sentence.
- Recognition: Spanish -> English, including vamos a + infinitive, which can
  mean "let's" or "we're going to".
- Each trap has its own note: vamos vs. no vayamos, the written accent when
  pronouns attach, the -s dropped before nos and se, pronoun placement in the
  negative, and the extra stem change in -ir verbs (durmamos) that -ar/-er
  verbs don't get (cerremos).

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


POS = "nosotros, afirmativo"
NEG = "nosotros, negativo"

# -- The rules on p. 70 -----------------------------------------------------------

rule = group("Reglas")
FORM = "Forming nosotros commands"
IR = "Let's go"
PRON = "Pronouns"
STEM = "Stem changes"
SUBJ = "Present subjunctive"
SPELL = "Spelling changes"

RULES = [
    rule("lets", FORM, "Nosotros/as commands correspond to the English {{c1::Let's}}."),
    rule(
        "subj",
        FORM,
        "Affirmative and negative nosotros commands use the first-person plural of the "
        "{{c1::present subjunctive}}.<br><i>Crucemos la calle.</i>",
    ),
    rule(
        "neg",
        FORM,
        "A negative nosotros command is no + {{c1::the same subjunctive form}}.<br>"
        "<i>Crucemos → No crucemos</i>",
        "The one exception is ir: vamos, but no vayamos.",
    ),
    rule(
        "vamos-a",
        FORM,
        "An affirmative Let's command can also be vamos a + {{c1::infinitive}}.<br>"
        "<i>Vamos a cruzar la calle.</i>",
    ),
    rule(
        "vamos-a-ambiguous",
        FORM,
        "Besides Let's, vamos a + infinitive can mean {{c1::we're going to}} (do something).",
        "Context and tone of voice decide which.",
    ),
    rule(
        "ir-pos",
        IR,
        "Let's go uses the present {{c1::indicative}} of ir (vamos), not the subjunctive.",
    ),
    rule(
        "ir-neg",
        IR,
        "Let's not go uses the {{c1::subjunctive}}: no vayamos.",
    ),
    rule(
        "pron-pos",
        PRON,
        "Object pronouns are always {{c1::attached}} to affirmative nosotros commands.<br>"
        "<i>Firmémoslo.</i>",
    ),
    rule(
        "pron-accent",
        PRON,
        "When a pronoun is attached, a written accent is added to keep the "
        "{{c1::original stress}}.<br><i>firmemos → firmémoslo</i>",
    ),
    rule(
        "pron-neg",
        PRON,
        "Object pronouns go {{c1::in front of}} negative nosotros commands.<br>"
        "<i>No les paguemos el préstamo.</i>",
    ),
    rule(
        "drop-s-nos",
        PRON,
        "When nos is attached to an affirmative nosotros command, the verb drops its final "
        "{{c1::-s}}.<br><i>sentemos + nos → sentémonos</i>",
    ),
    rule(
        "drop-s-se",
        PRON,
        "When se is attached to an affirmative nosotros command, the verb drops its final "
        "{{c1::-s}}.<br><i>demos + se + lo → démoselo</i>",
    ),
    rule(
        "stem-ir",
        STEM,
        "Stem-changing {{c1::-ir}} verbs have an extra stem change in the nosotros form.<br>"
        "<i>dormir → durmamos</i>",
    ),
    rule(
        "stem-ar-er",
        STEM,
        "Stem-changing -ar and -er verbs have {{c1::no}} stem change in the nosotros form.<br>"
        "<i>cerrar → cerremos</i>",
        "Not cierremos.",
    ),
    rule(
        "subj-stem",
        SUBJ,
        "The present subjunctive starts from the {{c1::yo}} present form, minus the -o.<br>"
        "<i>digo → dig- → digamos</i>",
    ),
    rule(
        "subj-ar",
        SUBJ,
        "-ar verbs: the nosotros command ends in {{c1::-emos}}.<br><i>cenar → cenemos</i>",
    ),
    rule(
        "subj-er-ir",
        SUBJ,
        "-er and -ir verbs: the nosotros command ends in {{c1::-amos}}.<br><i>leer → leamos</i>",
    ),
    rule(
        "subj-dishes",
        SUBJ,
        "A verb has an irregular subjunctive when its yo form does not end in {{c1::-o}}.",
        "doy, voy, sé, he, estoy, soy: the DISHES verbs (dar, ir, saber, haber, estar, ser).",
    ),
    rule(
        "zar",
        SPELL,
        "-zar verbs: z → c before e.<br>cruzar → {{c1::crucemos}}",
    ),
    rule(
        "gar",
        SPELL,
        "-gar verbs: g → gu before e.<br>pagar → {{c1::paguemos}}",
        "Keeps the hard g sound.",
    ),
    rule(
        "car",
        SPELL,
        "-car verbs: c → qu before e.<br>buscar → {{c1::busquemos}}",
        "Keeps the hard k sound.",
    ),
]

# -- Forms: the page's examples, ¡Inténtalo!, and Wyatt's verb list --------------


def forms(tag: str):
    """Return a builder for production cards: verb + person on top, English cue below."""
    note = group(tag)

    def form(verb: str, who: str, sentence: str, cue: str, extra: str = "") -> dict[str, str]:
        slug = verb if who == POS else f"{verb}.neg"
        return note(slug, f"{verb} · {who}", sentence + en(cue), extra)

    return form


page = forms("Pagina")
PAGE = [
    page("cruzar", POS, "{{c1::Crucemos}} la calle.", "Let's cross the street.", "z → c before e."),
    page("cruzar", NEG, "No {{c1::crucemos}} la calle.", "Let's not cross the street."),
    page(
        "comprar",
        POS,
        "Olga Lucía, tú y yo {{c1::compremos}} las flores.",
        "Let's buy the flowers.",
    ),
    page("firmar", POS, "{{c1::Firmemos}} el cheque.", "Let's sign the check."),
    page("escribir", POS, "{{c1::Escribamos}} a Ana y Raúl.", "Let's write to Ana and Raúl."),
]

intentalo = forms("Intentalo")
INTENTALO = [
    intentalo("estudiar", POS, "{{c1::Estudiemos}} para el examen.", "Let's study for the exam."),
    intentalo("cenar", POS, "{{c1::Cenemos}} en casa.", "Let's have dinner at home."),
    intentalo("leer", POS, "{{c1::Leamos}} el capítulo.", "Let's read the chapter."),
    intentalo("decidir", POS, "{{c1::Decidamos}} juntos.", "Let's decide together."),
    intentalo(
        "decir",
        POS,
        "{{c1::Digamos}} la verdad.",
        "Let's tell the truth.",
        "From yo digo.",
    ),
    intentalo(
        "cerrar",
        POS,
        "{{c1::Cerremos}} la puerta.",
        "Let's close the door.",
        "No stem change: -ar stem-changers keep e in nosotros.",
    ),
    intentalo(
        "levantarse",
        POS,
        "{{c1::Levantémonos}} temprano.",
        "Let's get up early.",
        "levantemos + nos: drop the -s, add the accent.",
    ),
    intentalo(
        "levantarse",
        NEG,
        "No {{c1::nos levantemos}} tarde.",
        "Let's not get up late.",
        "Negative: nos goes before the verb, and the -s stays.",
    ),
    intentalo(
        "irse",
        POS,
        "{{c1::Vámonos}}, ya es tarde.",
        "Let's go (leave), it's late.",
        "vamos + nos: drop the -s, add the accent.",
    ),
    intentalo(
        "irse",
        NEG,
        "No {{c1::nos vayamos}} todavía.",
        "Let's not leave yet.",
        "Negative goes back to the subjunctive.",
    ),
]

verb = forms("Irregulares")
VERBS = [
    verb("ser", POS, "{{c1::Seamos}} honestos.", "Let's be honest.", "Irregular: yo soy."),
    verb(
        "ir",
        POS,
        "{{c1::Vamos}} a la pescadería.",
        "Let's go to the fish market.",
        "Indicative vamos, not vayamos.",
    ),
    verb(
        "ir",
        NEG,
        "No {{c1::vayamos}} a la pescadería.",
        "Let's not go to the fish market.",
        "The negative uses the subjunctive.",
    ),
    verb(
        "estar",
        POS,
        "{{c1::Estemos}} listos a las ocho.",
        "Let's be ready at eight.",
        "Irregular: yo estoy.",
    ),
    verb(
        "saber",
        POS,
        "{{c1::Sepamos}} todo el vocabulario.",
        "Let's know all the vocabulary.",
        "Irregular: yo sé.",
    ),
    verb("dar", POS, "{{c1::Demos}} una fiesta.", "Let's throw a party.", "Irregular: yo doy."),
    verb(
        "ver",
        POS,
        "{{c1::Veamos}} qué pasa.",
        "Let's see what happens.",
        "Regular: yo veo → ve- + -amos.",
    ),
    verb(
        "dormirse",
        POS,
        "{{c1::Durmámonos}} temprano.",
        "Let's go to sleep early.",
        "o → u (the -ir change), drop the -s before nos, add the accent.",
    ),
    verb(
        "dormirse",
        NEG,
        "No {{c1::nos durmamos}} en clase.",
        "Let's not fall asleep in class.",
        "o → u, not ue; nos goes before the verb.",
    ),
]

# -- Pronouns: the page's examples ---------------------------------------------

pro = group("Pronombres")
TRANSLATE = "Translate"
PRONOUNS = [
    pro("firmemoslo", f"{TRANSLATE} (lo = el cheque)", "Let's sign it.<br>{{c1::Firmémoslo.}}"),
    pro(
        "escribamosles",
        f"{TRANSLATE} (les = Ana y Raúl)",
        "Let's write to them.<br>{{c1::Escribámosles.}}",
    ),
    pro(
        "no-les-paguemos",
        f"{TRANSLATE} (pagar)",
        "Let's not pay them the loan.<br>{{c1::No les paguemos el préstamo.}}",
    ),
    pro(
        "no-se-lo-digamos",
        f"{TRANSLATE} (decir)",
        "Let's not tell it to them.<br>{{c1::No se lo digamos a ellos.}}",
    ),
    pro("sentemonos", f"{TRANSLATE} (sentarse)", "Let's sit there.<br>{{c1::Sentémonos allí.}}"),
    pro("demoselo", f"{TRANSLATE} (dar)", "Let's give it to her.<br>{{c1::Démoselo a ella.}}"),
    pro(
        "mandemoselo",
        f"{TRANSLATE} (mandar)",
        "Let's send it to them.<br>{{c1::Mandémoselo a ellos.}}",
    ),
]

# -- Recognition: Spanish -> English ---------------------------------------------

rec = group("Reconocer")
MEANS = "What does it mean?"
RECOGNITION = [
    rec(
        "vamos-a-cruzar",
        MEANS,
        "Vamos a cruzar la calle.<br>{{c1::Let's cross the street.}}",
        "vamos a + infinitive as a command.",
    ),
    rec(
        "vamos-a-trabajar",
        MEANS,
        "Vamos a trabajar mucho.<br>{{c1::We're going to work a lot.}}",
        "The same structure can mean Let's; context and tone decide.",
    ),
    rec("sentemonos", MEANS, "Sentémonos allí.<br>{{c1::Let's sit there.}}"),
    rec(
        "no-se-lo-digamos", MEANS, "No se lo digamos a ellos.<br>{{c1::Let's not tell it to them.}}"
    ),
    rec("no-nos-vayamos", MEANS, "No nos vayamos.<br>{{c1::Let's not leave.}}"),
]

# -- Fix the mistake -----------------------------------------------------------

fix = group("Corregir")
FIX = "Fix the mistake"
FIXES = [
    fix(
        "vayamos",
        f"{FIX} (Let's go)",
        "<s>Vayamos a la playa.</s><br>{{c1::Vamos a la playa.}}",
        "Affirmative let's go is vamos.",
    ),
    fix(
        "sentemosnos",
        FIX,
        "<s>Sentémosnos allí.</s><br>{{c1::Sentémonos allí.}}",
        "Drop the -s before nos.",
    ),
    fix(
        "demosselo",
        FIX,
        "<s>Démosselo a ella.</s><br>{{c1::Démoselo a ella.}}",
        "Drop the -s before se.",
    ),
    fix("vamosnos", FIX, "<s>Vámosnos.</s><br>{{c1::Vámonos.}}", "Drop the -s before nos."),
    fix(
        "firmemoslo",
        FIX,
        "<s>Firmemoslo.</s><br>{{c1::Firmémoslo.}}",
        "The attached pronoun needs a written accent.",
    ),
    fix(
        "no-firmemoslo",
        FIX,
        "<s>No firmémoslo.</s><br>{{c1::No lo firmemos.}}",
        "Negative: the pronoun goes in front.",
    ),
    fix(
        "no-nos-vamonos",
        FIX,
        "<s>No nos vámonos.</s><br>{{c1::No nos vayamos.}}",
        "The negative of vámonos is no nos vayamos.",
    ),
    fix(
        "duermamos",
        FIX,
        "<s>No nos duermamos.</s><br>{{c1::No nos durmamos.}}",
        "-ir stem-changers: o → u in nosotros.",
    ),
    fix(
        "cierremos",
        FIX,
        "<s>Cierremos la puerta.</s><br>{{c1::Cerremos la puerta.}}",
        "-ar stem-changers don't change in nosotros.",
    ),
    fix(
        "cruzemos",
        FIX,
        "<s>Cruzemos la calle.</s><br>{{c1::Crucemos la calle.}}",
        "z → c before e.",
    ),
]


class Mandatos(Deck):
    deck_name = "School::Español 3 Honores::Mandatos (nosotros)"
    model_name = "ankitron::Cloze with topic (Español)"

    notes = InlineSource(RULES + PAGE + INTENTALO + VERBS + PRONOUNS + RECOGNITION + FIXES)

    note_id = notes.Field("id", pk=PKStrategy.FIELD_VALUE, internal=True)
    section = notes.Field("group", internal=True)
    topic = notes.Field("topic")
    text = notes.Field("text", kind=FieldKind.CLOZE, html=True)
    extra = notes.Field("extra", html=True)

    tags = ["mandatos", "nosotros", "spanish-3", Tag.from_field(section, prefix="Mandatos")]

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
