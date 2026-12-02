"""
Español 3 Honores: mandatos (commands).

Scope (Wyatt's list for the Dec 7 quiz): ser, ir, estar, saber, dar, ver and
dormirse in the tú (affirmative and negative), Ud., Uds. and nosotros commands;
how reflexive pronouns work in commands; and the rules for when the irregular
forms apply. Built from standard Spanish grammar (no class handout).

Card design:
- One fact per card. A note with one deletion is one card; nothing here clozes a
  list, and each item of a set (the 8 irregular tú commands, the spelling
  changes) is its own note.
- Production first: the front gives the verb, the person and an English cue, and
  the deletion is the Spanish form inside a short example sentence.
- Recognition notes go the other way (Spanish form -> which verb), for the forms
  that look alike (ve, sé, vaya/vea).
- Each trap gets its own note: the written accent when pronouns attach, the
  dormirse o->ue / o->u stem change, pronoun placement, vamos, and the -s or -n
  that drops or stays before nos/se.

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


TU_POS = "tú, afirmativo"
TU_NEG = "tú, negativo"
UD = "Ud."
UDS = "Uds."
UD_NEG = "Ud., negativo"
UDS_NEG = "Uds., negativo"
NOS_POS = "nosotros, afirmativo"
NOS_NEG = "nosotros, negativo"


def forms(verb: str):
    """Return a builder for one verb's command forms: production cards with an English cue."""
    note = group("Irregulares")

    def form(slug: str, who: str, sentence: str, cue: str, extra: str = "") -> dict[str, str]:
        return note(f"{verb}.{slug}", f"{verb} · {who}", sentence + en(cue), extra)

    return form


# -- When to use which form ---------------------------------------------------

rule = group("Reglas")
WHICH = "Which form?"
SUBJ = "Present subjunctive"
SPELL = "Spelling changes"

RULES = [
    rule(
        "tu-pos",
        WHICH,
        "A regular tú affirmative command is the {{c1::él/ella present}} form.<br>"
        "<i>hablar → habla</i>",
    ),
    rule(
        "tu-neg",
        WHICH,
        "A tú negative command is no + the {{c1::present subjunctive}} tú form.<br>"
        "<i>hablar → no hables</i>",
    ),
    rule(
        "ud",
        WHICH,
        "Ud. and Uds. commands, affirmative and negative, use the {{c1::present subjunctive}}.<br>"
        "<i>hablar → hable, hablen</i>",
    ),
    rule(
        "nos",
        WHICH,
        "Nosotros commands (“let's …”) use the {{c1::present subjunctive}} nosotros form.<br>"
        "<i>hablar → hablemos</i>",
    ),
    rule(
        "nos-ir",
        WHICH,
        "The one exception for nosotros: “let's go” is {{c1::vamos}}, not vayamos.",
        "The negative is regular again: no vayamos.",
    ),
    rule(
        "tu-irr-count",
        WHICH,
        "How many verbs have an irregular tú affirmative command? {{c1::Eight}}",
        "decir, hacer, ir, poner, salir, ser, tener, venir",
    ),
    rule(
        "tu-irr-neg",
        WHICH,
        "The irregular tú affirmatives are irregular only in the affirmative: "
        "hacer → haz, but no {{c1::hagas}}.",
        "The negative comes from the subjunctive like any other verb.",
    ),
    rule(
        "subj-stem",
        SUBJ,
        "The present subjunctive starts from the {{c1::yo}} present form, minus the -o.<br>"
        "<i>tengo → teng-</i>",
    ),
    rule(
        "subj-ar",
        SUBJ,
        "In the subjunctive, -ar verbs take {{c1::-e}} endings.<br><i>hablar → hable</i>",
        "The “opposite vowel”.",
    ),
    rule(
        "subj-er-ir",
        SUBJ,
        "In the subjunctive, -er and -ir verbs take {{c1::-a}} endings.<br>"
        "<i>comer → coma, vivir → viva</i>",
        "The “opposite vowel”.",
    ),
    rule(
        "subj-yo",
        SUBJ,
        "A yo-form irregularity carries into the subjunctive: tener (tengo) → Ud. {{c1::tenga}}",
    ),
    rule(
        "subj-ver",
        SUBJ,
        "ver is regular in commands because its yo form, {{c1::veo}}, ends in -o.",
        "veo → vea, veas, vean, veamos",
    ),
    rule(
        "subj-dishes",
        SUBJ,
        "A verb has an irregular subjunctive when its yo form does not end in {{c1::-o}}.",
        "doy, voy, sé, he, estoy, soy: the DISHES verbs (dar, ir, saber, haber, estar, ser).",
    ),
    rule(
        "subj-dormir",
        SUBJ,
        "dormir's stem change in tú, Ud. and Uds. commands: o → {{c1::ue}}",
        "duerme, no duermas, duerma, duerman",
    ),
    rule(
        "subj-dormir-nos",
        SUBJ,
        "dormir's stem change in the nosotros command: o → {{c1::u}}",
        "durmamos, not duermamos. Other -ir stem-changers do the same (pedir → pidamos).",
    ),
    rule(
        "car",
        SPELL,
        "-car verbs: c → qu before e.<br>buscar → Ud. {{c1::busque}}",
        "Keeps the hard k sound.",
    ),
    rule(
        "gar",
        SPELL,
        "-gar verbs: g → gu before e.<br>llegar → no {{c1::llegues}}",
        "Keeps the hard g sound.",
    ),
    rule(
        "zar",
        SPELL,
        "-zar verbs: z → c before e.<br>empezar → Ud. {{c1::empiece}}",
        "Spanish doesn't write ze; the stem change (e → ie) stays too.",
    ),
]

# -- The 8 irregular tú affirmatives (ir and ser are under their verbs) --------

tu = group("Tu-irregulares")
TU_IRR = [
    tu("decir", f"decir · {TU_POS}", "¡{{c1::Di}} la verdad!" + en("Tell the truth!")),
    tu("hacer", f"hacer · {TU_POS}", "{{c1::Haz}} la tarea." + en("Do your homework.")),
    tu("poner", f"poner · {TU_POS}", "{{c1::Pon}} la mesa." + en("Set the table.")),
    tu("salir", f"salir · {TU_POS}", "{{c1::Sal}} de la cocina." + en("Get out of the kitchen.")),
    tu("tener", f"tener · {TU_POS}", "¡{{c1::Ten}} cuidado!" + en("Be careful!")),
    tu("venir", f"venir · {TU_POS}", "¡{{c1::Ven}} acá!" + en("Come here!")),
]

# -- The quiz verbs, every person ----------------------------------------------

ser = forms("ser")
ir = forms("ir")
estar = forms("estar")
saber = forms("saber")
dar = forms("dar")
ver = forms("ver")

VERBS = [
    ser(
        "tu-pos",
        TU_POS,
        "¡{{c1::Sé}} paciente!",
        "Be patient!",
        "Irregular tú command. The accent tells it apart from the pronoun se.",
    ),
    ser("tu-neg", TU_NEG, "¡No {{c1::seas}} tan negativo!", "Don't be so negative!"),
    ser("ud", UD, "{{c1::Sea}} puntual, señor.", "Be on time, sir."),
    ser("uds", UDS, "{{c1::Sean}} amables con los nuevos.", "Be kind to the new students."),
    ser("nos-pos", NOS_POS, "¡{{c1::Seamos}} honestos!", "Let's be honest!"),
    ser("nos-neg", NOS_NEG, "No {{c1::seamos}} groseros.", "Let's not be rude."),
    ir(
        "tu-pos",
        TU_POS,
        "{{c1::Ve}} a tu cuarto.",
        "Go to your room.",
        "Irregular tú command, spelled the same as ver's (ve).",
    ),
    ir("tu-neg", TU_NEG, "No {{c1::vayas}} al parque solo.", "Don't go to the park alone."),
    ir("ud", UD, "{{c1::Vaya}} derecho dos cuadras.", "Go straight two blocks."),
    ir("uds", UDS, "{{c1::Vayan}} a la oficina.", "Go to the office."),
    ir(
        "nos-pos",
        NOS_POS,
        "¡{{c1::Vamos}} a la playa!",
        "Let's go to the beach!",
        "The exception: the affirmative uses vamos, not vayamos.",
    ),
    ir(
        "nos-neg",
        NOS_NEG,
        "No {{c1::vayamos}} al cine hoy.",
        "Let's not go to the movies today.",
        "The negative goes back to the subjunctive.",
    ),
    estar(
        "tu-pos",
        TU_POS,
        "{{c1::Está}} listo a las ocho.",
        "Be ready at eight.",
        "Regular (the él form), accent included. You'll also hear estate, from estarse.",
    ),
    estar(
        "tu-neg",
        TU_NEG,
        "No {{c1::estés}} nervioso.",
        "Don't be nervous.",
        "Irregular subjunctive: the stress falls on the ending, so it takes an accent.",
    ),
    estar("ud", UD, "{{c1::Esté}} aquí a las tres.", "Be here at three."),
    estar("uds", UDS, "{{c1::Estén}} tranquilos.", "Stay calm."),
    estar(
        "nos-pos",
        NOS_POS,
        "{{c1::Estemos}} listos temprano.",
        "Let's be ready early.",
        "No accent: the stress falls on -te- naturally.",
    ),
    estar("nos-neg", NOS_NEG, "No {{c1::estemos}} tristes.", "Let's not be sad."),
    saber(
        "tu-pos",
        TU_POS,
        "{{c1::Sabe}} que siempre puedes llamarme.",
        "Know that you can always call me.",
        "Regular (the él form). Don't mix it up with sé, from ser.",
    ),
    saber(
        "tu-neg",
        TU_NEG,
        "No {{c1::sepas}} solo las reglas; practícalas.",
        "Don't just know the rules; practice them.",
        "Irregular subjunctive: yo sé doesn't end in -o.",
    ),
    saber("ud", UD, "{{c1::Sepa}} la respuesta para mañana.", "Know the answer by tomorrow."),
    saber(
        "uds", UDS, "{{c1::Sepan}} el vocabulario para el lunes.", "Know the vocabulary by Monday."
    ),
    saber(
        "nos-pos", NOS_POS, "{{c1::Sepamos}} todos los mandatos.", "Let's know all the commands."
    ),
    saber(
        "nos-neg", NOS_NEG, "No {{c1::sepamos}} solo la teoría.", "Let's not just know the theory."
    ),
    dar(
        "tu-pos",
        TU_POS,
        "{{c1::Da}} las gracias.",
        "Say thank you.",
        "Regular (the él form).",
    ),
    dar(
        "tu-neg",
        TU_NEG,
        "No le {{c1::des}} tu contraseña a nadie.",
        "Don't give your password to anyone.",
    ),
    dar(
        "ud",
        UD,
        "{{c1::Dé}} su nombre en la recepción.",
        "Give your name at the front desk.",
        "The accent tells it apart from the preposition de.",
    ),
    dar("uds", UDS, "{{c1::Den}} un paseo.", "Take a walk."),
    dar("nos-pos", NOS_POS, "{{c1::Demos}} una fiesta.", "Let's throw a party."),
    dar("nos-neg", NOS_NEG, "No le {{c1::demos}} más tiempo.", "Let's not give it more time."),
    ver(
        "tu-pos",
        TU_POS,
        "{{c1::Ve}} esta película; es buenísima.",
        "Watch this movie; it's great.",
        "Regular (the él form), spelled the same as ir's ve.",
    ),
    ver(
        "tu-neg",
        TU_NEG,
        "No {{c1::veas}} el final primero.",
        "Don't watch the ending first.",
        "Regular: veo → ve- + -as.",
    ),
    ver("ud", UD, "{{c1::Vea}} la página diez.", "See page ten."),
    ver("uds", UDS, "{{c1::Vean}} el video para mañana.", "Watch the video for tomorrow."),
    ver("nos-pos", NOS_POS, "{{c1::Veamos}} qué pasa.", "Let's see what happens."),
    ver("nos-neg", NOS_NEG, "No {{c1::veamos}} la tele esta noche.", "Let's not watch TV tonight."),
]

# -- Reflexive commands: dormirse and irse --------------------------------------


def reflexive(verb: str):
    """Return a builder for a reflexive verb's commands (pronoun inside the deletion)."""
    note = group("Reflexivos")

    def form(slug: str, who: str, sentence: str, cue: str, extra: str = "") -> dict[str, str]:
        return note(f"{verb}.{slug}", f"{verb} · {who}", sentence + en(cue), extra)

    return form


dormirse = reflexive("dormirse")
irse = reflexive("irse")

REFLEXIVE_VERBS = [
    dormirse(
        "tu-pos",
        TU_POS,
        "{{c1::Duérmete}} ya; es tarde.",
        "Go to sleep now; it's late.",
        "o → ue; te attached; the accent keeps the stress on duer-.",
    ),
    dormirse(
        "tu-neg",
        TU_NEG,
        "No {{c1::te duermas}} en clase.",
        "Don't fall asleep in class.",
        "Negative: te goes before the verb; subjunctive with o → ue.",
    ),
    dormirse(
        "ud",
        UD,
        "{{c1::Duérmase}} temprano antes del examen.",
        "Go to sleep early before the exam.",
    ),
    dormirse(
        "ud-neg", UD_NEG, "No {{c1::se duerma}} en la reunión.", "Don't fall asleep in the meeting."
    ),
    dormirse(
        "uds", UDS, "{{c1::Duérmanse}}, niños.", "Go to sleep, kids.", "The -n stays before se."
    ),
    dormirse(
        "uds-neg", UDS_NEG, "No {{c1::se duerman}} en el autobús.", "Don't fall asleep on the bus."
    ),
    dormirse(
        "nos-pos",
        NOS_POS,
        "{{c1::Durmámonos}} temprano hoy.",
        "Let's go to sleep early today.",
        "durmamos + nos: drop the -s, o → u (not ue), add the accent.",
    ),
    dormirse(
        "nos-neg",
        NOS_NEG,
        "No {{c1::nos durmamos}} en la película.",
        "Let's not fall asleep during the movie.",
        "o → u in nosotros; nos goes before the verb.",
    ),
    irse(
        "tu-pos",
        TU_POS,
        "¡{{c1::Vete}} de aquí!",
        "Get out of here!",
        "ve + te. No accent: a one-syllable command with one pronoun.",
    ),
    irse("tu-neg", TU_NEG, "No {{c1::te vayas}} todavía.", "Don't leave yet."),
    irse("ud", UD, "{{c1::Váyase}}, por favor.", "Please leave."),
    irse("uds", UDS, "{{c1::Váyanse}} a casa.", "Go home.", "The -n stays before se."),
    irse(
        "nos-pos",
        NOS_POS,
        "{{c1::Vámonos}}, ya es tarde.",
        "Let's go, it's late.",
        "vamos + nos: drop the -s, add the accent.",
    ),
    irse("nos-neg", NOS_NEG, "No {{c1::nos vayamos}} sin Ana.", "Let's not leave without Ana."),
]

# -- Pronoun placement and accents ----------------------------------------------

pro = group("Pronombres")
PLACE = "Pronoun placement"
ACCENT = "Written accents"

PRONOUNS = [
    pro(
        "pos",
        PLACE,
        "In an affirmative command, pronouns are {{c1::attached to the end}} of the verb.<br>"
        "<i>siéntate</i>",
    ),
    pro(
        "neg",
        PLACE,
        "In a negative command, pronouns go {{c1::between no and the verb}}.<br>"
        "<i>no te sientes</i>",
    ),
    pro(
        "refl-tu",
        PLACE,
        "The reflexive pronoun in a tú command: {{c1::te}}",
        "duérmete, no te duermas",
    ),
    pro(
        "refl-ud",
        PLACE,
        "The reflexive pronoun in Ud. and Uds. commands: {{c1::se}}",
        "duérmase, duérmanse",
    ),
    pro(
        "refl-nos",
        PLACE,
        "The reflexive pronoun in a nosotros command: {{c1::nos}}",
        "durmámonos, no nos durmamos",
    ),
    pro(
        "nos-drop-s",
        PLACE,
        "Affirmative nosotros + nos: the verb drops its final {{c1::-s}}.<br>"
        "<i>sentemos + nos → sentémonos</i>",
    ),
    pro(
        "uds-keep-n",
        PLACE,
        "Affirmative Uds. + se: the verb {{c1::keeps}} its final -n.<br>"
        "<i>sienten + se → siéntense</i>",
        "Not siéntesen.",
    ),
    pro(
        "accent-why",
        ACCENT,
        "Attaching pronouns to a command often needs a {{c1::written accent}}, "
        "to keep the stress where it was.<br><i>lava + te → lávate</i>",
    ),
    pro(
        "accent-where",
        ACCENT,
        "The accent goes on the syllable that was stressed {{c1::in the bare command}}.<br>"
        "<i>DUER-me → DUÉR-me-te</i>",
    ),
    pro(
        "accent-one",
        ACCENT,
        "One-syllable command + one pronoun: {{c1::no}} accent.<br><i>di + me → dime</i>",
        "Same for vete, ponte, hazlo.",
    ),
    pro(
        "accent-two",
        ACCENT,
        "One-syllable command + two pronouns: di + me + lo → {{c1::dímelo}}",
        "Three syllables now, so the accent comes back.",
    ),
]

# -- Use it: translate, fix, recognize -----------------------------------------

tr = group("Traducir")
TRANSLATE = "Translate"
TRANSLATIONS = [
    tr("dime", f"{TRANSLATE} (tú)", "Tell me the truth.<br>{{c1::Dime la verdad.}}"),
    tr("damelo", f"{TRANSLATE} (tú; it = el libro)", "Give it to me.<br>{{c1::Dámelo.}}"),
    tr(
        "no-me-lo-des",
        f"{TRANSLATE} (tú; it = el libro)",
        "Don't give it to me.<br>{{c1::No me lo des.}}",
    ),
    tr("sentemonos", f"{TRANSLATE} (sentarse)", "Let's sit down.<br>{{c1::Sentémonos.}}"),
    tr(
        "sientense",
        f"{TRANSLATE} (Uds., sentarse)",
        "Sit down, please.<br>{{c1::Siéntense, por favor.}}",
    ),
    tr("no-llegues", f"{TRANSLATE} (tú, llegar)", "Don't be late.<br>{{c1::No llegues tarde.}}"),
    tr("sean-buenos", f"{TRANSLATE} (Uds., ser)", "Be good.<br>{{c1::Sean buenos.}}"),
]

fix = group("Corregir")
FIX = "Fix the mistake"
FIXES = [
    fix(
        "no-duermete",
        FIX,
        "<s>No duérmete.</s><br>{{c1::No te duermas.}}",
        "Negative: pronoun before the verb, subjunctive.",
    ),
    fix(
        "te-duerme",
        f"{FIX} (tú, affirmative)",
        "<s>Te duerme.</s><br>{{c1::Duérmete.}}",
        "Affirmative: pronoun attached.",
    ),
    fix(
        "duermete",
        FIX,
        "<s>Duermete.</s><br>{{c1::Duérmete.}}",
        "Attaching te moves the stress, so it needs the accent.",
    ),
    fix(
        "no-ve",
        f"{FIX} (tú)",
        "<s>No ve a la tienda.</s><br>{{c1::No vayas a la tienda.}}",
        "Negative tú uses the subjunctive.",
    ),
    fix(
        "vayamos", f"{FIX} (“let's go”)", "<s>Vayamos a la playa.</s><br>{{c1::Vamos a la playa.}}"
    ),
    fix(
        "durmamosnos", FIX, "<s>Durmámosnos.</s><br>{{c1::Durmámonos.}}", "Drop the -s before nos."
    ),
    fix("no-me-da", f"{FIX} (tú)", "<s>No me da el libro.</s><br>{{c1::No me des el libro.}}"),
    fix(
        "de-su-nombre",
        f"{FIX} (Ud.)",
        "<s>De su nombre.</s><br>{{c1::Dé su nombre.}}",
        "dé takes an accent.",
    ),
    fix("sabe-ud", f"{FIX} (Ud.)", "<s>Sabe la respuesta.</s><br>{{c1::Sepa la respuesta.}}"),
    fix(
        "sientesen",
        f"{FIX} (Uds.)",
        "<s>Siéntesen.</s><br>{{c1::Siéntense.}}",
        "The -n stays on the verb, before se.",
    ),
]

rec = group("Reconocer")
WHICH_VERB = "Which verb and person?"
RECOGNITION = [
    rec("ve-ir", WHICH_VERB, "¡<b>Ve</b> a casa!<br>{{c1::ir, tú affirmative}}", "Go home!"),
    rec(
        "ve-ver",
        WHICH_VERB,
        "<b>Ve</b> esta película.<br>{{c1::ver, tú affirmative}}",
        "Watch this movie.",
    ),
    rec("se-ser", WHICH_VERB, "¡<b>Sé</b> honesto!<br>{{c1::ser, tú affirmative}}", "Be honest!"),
    rec("vaya", WHICH_VERB, "<b>Vaya</b> con cuidado.<br>{{c1::ir, Ud.}}", "Go carefully."),
    rec("vea", WHICH_VERB, "<b>Vea</b> el mapa.<br>{{c1::ver, Ud.}}", "Look at the map."),
    rec("sepan", WHICH_VERB, "<b>Sepan</b> la fecha.<br>{{c1::saber, Uds.}}", "Know the date."),
]


class Mandatos(Deck):
    deck_name = "School::Español 3 Honores::Mandatos"
    model_name = "ankitron::Cloze with topic (Español)"

    notes = InlineSource(
        RULES + TU_IRR + VERBS + REFLEXIVE_VERBS + PRONOUNS + TRANSLATIONS + FIXES + RECOGNITION
    )

    note_id = notes.Field("id", pk=PKStrategy.FIELD_VALUE, internal=True)
    section = notes.Field("group", internal=True)
    topic = notes.Field("topic")
    text = notes.Field("text", kind=FieldKind.CLOZE, html=True)
    extra = notes.Field("extra", html=True)

    tags = ["mandatos", "spanish-3", Tag.from_field(section, prefix="Mandatos")]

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
