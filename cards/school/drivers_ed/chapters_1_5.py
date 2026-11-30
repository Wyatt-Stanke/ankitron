"""
Driver's Ed: NJ Driver Manual, Chapters 1-5 (from Wyatt's outline notes).

Card design:
- One cloze note per fact; a note with several deletions (c1, c2, ...) makes one
  card per deletion, each testing one thing.
- Numbers (ages, fees, distances, speeds, fines, times) are the main targets.
- Every note has a `topic` shown on the front, so similar numbers don't blur
  together (the 16/17/18/21 ages, the 14s, the $10/$6/$4 fees).
- Long lists from the notes (road-test checklist items, car-condition checks,
  documents) are left out or cut to the items worth recalling; sets make poor cards.

Note ids are stable slugs: editing a note's text keeps its review history,
renaming an id starts the note over.
"""

from ankitron import Card, Deck, FieldKind, InlineSource, PKStrategy, Tag


def chapter(tag: str):
    """Return a note builder bound to one chapter (tag doubles as the id prefix)."""

    def note(slug: str, topic: str, text: str, extra: str = "") -> dict[str, str]:
        return {
            "id": f"{tag}.{slug}",
            "chapter": tag,
            "topic": topic,
            "text": text,
            "extra": extra,
        }

    return note


# -- Chapter 1: The NJ driver license system ----------------------------------

ch1 = chapter("Ch1-Licensing")
LAWS = "License laws"
BASIC = "Basic automobile license"
PROB = "Probationary license"
POINTS = "6 Points of ID"
GDL = "Graduated licensing path"
PERMIT = "Permit restrictions"

CH1 = [
    ch1(
        "carry",
        LAWS,
        "Besides a valid license or validated permit, a NJ driver must carry valid "
        "{{c1::insurance}} and {{c2::registration}} cards.",
    ),
    ch1("address-change", LAWS, "Report a change of address to the MVC within {{c1::one week}}."),
    ch1("name-change", LAWS, "Report a legal name change to the MVC within {{c1::two weeks}}."),
    ch1(
        "out-of-state",
        LAWS,
        "Moving to NJ with a valid out-of-state license: apply for a NJ license within "
        "{{c1::60 days}}.",
    ),
    ch1(
        "consent",
        LAWS,
        "License applicants under {{c1::18}} need a consent form signed by a "
        "{{c2::parent or guardian}}.",
    ),
    ch1(
        "temp-license",
        "License issuance",
        "The temporary license or ID issued at the transaction is valid for {{c1::30 days}}.",
    ),
    ch1(
        "under-21-format",
        "License issuance",
        "Drivers under {{c1::21}} get a {{c2::vertical}}-format license or ID.",
    ),
    ch1("validity", "License issuance", "NJ licenses and IDs are valid for {{c1::4 years}}."),
    ch1("basic.age", BASIC, "Minimum age for a basic license: {{c1::18}}."),
    ch1(
        "permit-fee",
        "Fees",
        "A learner permit costs {{c1::$10}}.",
        "Same on the basic and probationary paths; the probationary path adds $4 for decals.",
    ),
    ch1(
        "basic.fee",
        BASIC,
        "Basic license fee: {{c1::$24}} standard, {{c2::$35}} REAL ID.",
    ),
    ch1("prob.age", PROB, "Minimum age for a probationary license: {{c1::17}}."),
    ch1("prob.fee", PROB, "Probationary license fee: {{c1::$6}}."),
    ch1(
        "prob.upgrade",
        PROB,
        "Return to an MVC Licensing Center after {{c1::one year}} to upgrade to a basic license.",
    ),
    ch1(
        "prob.upgrade-fee",
        PROB,
        "The prorated upgrade fee is usually {{c1::$19.50}} standard or {{c2::$29.00}} REAL ID.",
    ),
    ch1("points.total", POINTS, "A standard license applicant needs {{c1::6}} points of ID."),
    ch1(
        "points.mix",
        POINTS,
        "The 6 points must include at least one {{c1::primary}} document, at least one "
        "{{c2::secondary}} document, and proof of NJ {{c3::residential address}}.",
    ),
    ch1(
        "points.passport",
        POINTS,
        "A US passport, passport card, or US birth certificate is a {{c1::primary}} document "
        "worth {{c2::4}} points.",
    ),
    ch1(
        "points.nj-license",
        POINTS,
        "A NJ digitized driver license (including probationary) is a {{c1::secondary}} document "
        "worth {{c2::3}} points.",
    ),
    ch1(
        "residency.bank",
        "Proof of residency",
        "A bank or credit union statement counts if issued within {{c1::one year}}.",
    ),
    ch1(
        "residency.school",
        "Proof of residency",
        "A school report card, record, or transcript counts up to {{c1::two years}} old.",
    ),
    ch1(
        "ssn.card",
        "Proof of SSN",
        "A Social Security card is accepted only as the original: {{c1::no copies}}.",
    ),
    ch1(
        "ssn.w2",
        "Proof of SSN",
        "A W-2 or pay stub (with full name and SSN) must be issued within the past {{c1::year}}.",
    ),
    ch1(
        "paths.names",
        GDL,
        "Starting at 16 with a special learner permit is the {{c1::Early Bird}} path; starting "
        "at 17 with an examination permit is the {{c2::Young Adult}} path.",
    ),
    ch1("eb.permit-age", GDL, "Special learner permit: at least age {{c1::16}}."),
    ch1(
        "eb.permit-course",
        GDL,
        "A special learner permit requires enrollment in a {{c1::behind-the-wheel}} course, "
        "and the {{c2::approved instructor}} buys the permit.",
    ),
    ch1("eb.practice", GDL, "Supervised practice on a permit: at least {{c1::six months}}."),
    ch1(
        "eb.road-test",
        GDL,
        "To get a probationary license you must pass the MVC {{c1::road test}} and be at least "
        "{{c2::17}}.",
    ),
    ch1(
        "eb.unsupervised",
        GDL,
        "On a probationary license: at least {{c1::one year}} of unsupervised driving before the "
        "basic license.",
    ),
    ch1("ya.permit-age", GDL, "Examination permit (Young Adult path): at least age {{c1::17}}."),
    ch1(
        "curfew",
        PERMIT,
        "No driving between {{c1::11:01 pm}} and {{c2::5:00 am}}.",
        "Examination permits have the same restrictions as special learner permits.",
    ),
    ch1(
        "phones",
        PERMIT,
        "No {{c1::hand-held or hands-free}} phones or other electronic devices.",
    ),
    ch1(
        "supervisor",
        PERMIT,
        "The supervising driver sits in the front seat, is at least {{c1::21}}, holds a valid NJ "
        "license, and has at least {{c2::3}} years of driving experience.",
    ),
    ch1(
        "passengers",
        PERMIT,
        "Passengers: any parent, guardian, or dependent, plus {{c1::one}} additional passenger.",
    ),
    ch1(
        "decals",
        "GDL decals",
        "GDL drivers under {{c1::21}} must display {{c2::two}} red reflective decals.",
        "The decals cost $4, bought when the permit is issued.",
    ),
    ch1("decal-fee", "GDL decals", "A set of red GDL decals costs {{c1::$4}}."),
    ch1("nondriver-id", "Non-driver ID", "Minimum age for a non-driver ID: {{c1::14}}."),
    ch1(
        "next-of-kin",
        "Next-of-Kin Registry",
        "Anyone at least {{c1::14}} can register emergency contacts that only "
        "{{c2::law enforcement}} can see after a crash.",
    ),
]

# -- Chapter 2: Driver testing -----------------------------------------------

ch2 = chapter("Ch2-Testing")
KNOW = "Knowledge test"
ROAD = "Road test"

CH2 = [
    ch2(
        "real-id", "ID verification", "REAL ID applicants use the {{c1::2+1+6}} verification model."
    ),
    ch2(
        "questions",
        KNOW,
        "The knowledge test has {{c1::50}} questions, plus a survey question about "
        "{{c2::organ donation}}.",
    ),
    ch2("pass", KNOW, "Passing score: {{c1::80% (40 of 50)}}."),
    ch2("vision", KNOW, "Vision standard: {{c1::20/50}}, with or without corrective lenses."),
    ch2(
        "bring",
        ROAD,
        "Bring 6 points of ID, your {{c1::validated permit}}, and a vehicle with a valid "
        "{{c2::inspection sticker}}.",
    ),
    ch2(
        "brake-access",
        ROAD,
        "The examiner needs access to the {{c1::foot brake}} or a parking brake mounted to the "
        "{{c2::right}} of the driver.",
    ),
    ch2("self-parking", ROAD, "{{c1::Self-parking}} vehicles can't be used for the road test."),
    ch2(
        "accompany",
        ROAD,
        "If you drive to the test area, a {{c1::licensed driver}} must stay in the vehicle with "
        "you.",
    ),
    ch2("parking", ROAD, "The road test checks {{c1::parallel}} parking."),
    ch2(
        "rejection",
        ROAD,
        "A test vehicle is rejected for a bad inspection sticker, poor {{c1::brakes}}, unsafe "
        "{{c2::tires}}, an unclean {{c3::interior}}, or no access to the foot brake.",
    ),
]

# -- Chapter 3: Driver responsibility ----------------------------------------

ch3 = chapter("Ch3-Responsibility")
BELT = "Seat belt law"
KIDS = "Child passenger safety"
PARK = "Parking"
SIGNALS = "Hand signals"

CH3 = [
    ch3(
        "belt.primary",
        BELT,
        "Not wearing a belt is a primary offense for the driver, the {{c1::front-seat passenger}}, "
        "and children under {{c2::18}}.",
    ),
    ch3(
        "belt.responsible",
        BELT,
        "The driver is responsible for every passenger under {{c1::18}} wearing a belt.",
    ),
    ch3(
        "belt.survival",
        BELT,
        "Seat belts improve your chance of surviving a crash by {{c1::60%}}.",
    ),
    ch3(
        "kids.under-8",
        KIDS,
        "Children under age {{c1::8}} and under {{c2::57 inches (4 ft 9 in)}} ride in a "
        "forward-facing seat with a five-point harness, in a rear seat.",
    ),
    ch3(
        "kids.under-4",
        KIDS,
        "Children under age {{c1::4}} and under {{c2::40 pounds}} ride in a {{c3::rear-facing}} "
        "seat with a five-point harness, in a rear seat.",
    ),
    ch3("kids.rear-seat", KIDS, "Children under age {{c1::8}} must sit in a rear seat."),
    ch3(
        "kids.fine",
        KIDS,
        "Child-seat violation: a fine of {{c1::$50}} to {{c2::$75}}, plus fees and court costs.",
    ),
    ch3(
        "airbags",
        "Air bags",
        "Per NHTSA, frontal air bags saved {{c1::44,869}} lives from 1987 to 2015.",
    ),
    ch3(
        "co",
        "Carbon monoxide",
        "Carbon monoxide is {{c1::odorless}} and {{c2::colorless}}, and comes from vehicle "
        "{{c3::exhaust}}.",
    ),
    ch3(
        "start.gear",
        "Starting the car",
        "Before starting, the car should be in {{c1::park or neutral}} with the "
        "{{c2::parking brake}} set.",
    ),
    ch3("hands", "Steering", "Hand position on the wheel: {{c1::9 and 3}}."),
    ch3(
        "car-length",
        "Stopping distance",
        "General following rule: {{c1::one car length}} for every {{c2::10 mph}}.",
    ),
    ch3("braking", "Braking", "Stop with {{c1::steady, gentle}} pressure on the brake."),
    ch3(
        "signal.stop",
        SIGNALS,
        "Stop or slow down: arm {{c1::down}}, palm facing {{c2::the rear}}.",
    ),
    ch3("signal.right", SIGNALS, "Right turn: arm {{c1::up}}."),
    ch3("signal.left", SIGNALS, "Left turn: arm {{c1::straight out}}."),
    ch3("horn", SIGNALS, "The horn is a {{c1::warning}} signal."),
    ch3("reverse.speed", "Driving in reverse", "Back up at {{c1::2-4 mph}}."),
    ch3(
        "reverse.posture",
        "Driving in reverse",
        "Turn head and body to the {{c1::right}}, right arm over the passenger seat, left hand "
        "at the {{c2::top}} of the wheel.",
    ),
    ch3("turn-signal", "Turning", "Signal at least {{c1::100 feet}} before any turn."),
    ch3(
        "k-turn",
        "K-turn (3-point turn)",
        "Start from the {{c1::right}} edge of the road; the first move is forward with the wheel "
        "turned {{c2::left}}.",
    ),
    ch3(
        "downhill",
        PARK,
        "Facing downhill: set the brake and turn the wheels {{c1::toward}} the curb.",
        "Down & in; up, up & away.",
    ),
    ch3(
        "uphill",
        PARK,
        "Facing uphill: set the brake and turn the wheels {{c1::away from}} the curb.",
        "Down & in; up, up & away.",
    ),
    ch3(
        "parallel.gap",
        PARK,
        "Parallel parking: pull up alongside the car in front, about {{c1::2-4 feet}} away.",
    ),
    ch3(
        "parallel.wheel",
        PARK,
        "Parallel parking: back up about 2 feet with the wheel all the way {{c1::right}}; once "
        "your front clears the car ahead, turn it all the way {{c2::left}}.",
    ),
    ch3(
        "parallel.curb",
        PARK,
        "When parked, the tires should be no more than {{c1::6 inches}} from the curb.",
    ),
]

# -- Chapter 4: Safe driving rules and regulations ---------------------------

ch4 = chapter("Ch4-Rules")
SPEED = "NJ speed limits"
PASSING = "Passing"
STOP = "Required stops"

CH4 = [
    ch4(
        "speed.25",
        SPEED,
        "School zones, business, or residential districts: {{c1::25}} mph.",
    ),
    ch4("speed.35", SPEED, "Suburban business and residential districts: {{c1::35}} mph."),
    ch4("speed.50", SPEED, "Non-posted rural roadways: {{c1::50}} mph."),
    ch4("speed.55", SPEED, "Certain state highways (as posted) and interstates: {{c1::55}} mph."),
    ch4("speed.65", SPEED, "Certain interstate highways (as posted): {{c1::65}} mph."),
    ch4(
        "safe-corridors",
        "Safe Corridors",
        "The Safe Corridors law (July {{c1::2003}}) {{c2::doubles}} fines on certain state "
        "highways.",
    ),
    ch4("lines.solid", PASSING, "Both center lines solid: {{c1::no passing}}."),
    ch4("lines.one", PASSING, "One center line broken: pass only on the {{c1::broken-line}} side."),
    ch4("lines.both", PASSING, "Both center lines broken: passing allowed on {{c1::both sides}}."),
    ch4(
        "lines.finish", PASSING, "Finish passing before the center lines turn {{c1::solid}} again."
    ),
    ch4(
        "right-side",
        PASSING,
        "Passing on the right is allowed only with {{c1::more than one lane}} going your "
        "direction.",
    ),
    ch4(
        "no-pass",
        PASSING,
        "Don't pass on a hill or {{c1::curve}}, at an intersection or {{c2::railroad crossing}}, "
        "on narrow bridges or in tunnels, or behind a vehicle stopped for a {{c3::pedestrian}}.",
    ),
    ch4("keep-right", "Keeping right", "Keep to the {{c1::right}} except when passing."),
    ch4(
        "crosswalk.stop",
        "Pedestrians in a crosswalk",
        "You must come to a {{c1::complete stop}}, not just slow down or yield.",
    ),
    ch4(
        "crosswalk.penalty",
        "Pedestrians in a crosswalk",
        "Failing to stop: up to a {{c1::$500}} fine, up to {{c2::25 days}} in jail, community "
        "service, up to {{c3::six months}} suspension, and {{c4::2}} points.",
    ),
    ch4(
        "intersection.controlled",
        "Intersections",
        "Regulated by signals, signs, or a police officer: {{c1::controlled}}. No signal or "
        "device: {{c2::uncontrolled}}.",
    ),
    ch4(
        "traffic-circle",
        "Traffic circles",
        "NJ has {{c1::no set rules}} for traffic circles; common sense and caution prevail.",
    ),
    ch4(
        "accel-lane",
        "Highways",
        "Extra lanes at a highway entrance for getting up to speed: {{c1::acceleration}} lanes.",
    ),
    ch4(
        "decel-lane",
        "Highways",
        "Extra lanes at an exit: {{c1::deceleration}} lanes, usually on the {{c2::right}}.",
    ),
    ch4("curve", "Curves", "Slow down {{c1::before}} entering a curve."),
    ch4(
        "rtor",
        "Turning",
        "Right on red is legal after a {{c1::full stop}}, unless a {{c2::No Turn on Red}} sign is "
        "posted.",
    ),
    ch4(
        "left-4lane",
        "Turning",
        "Left from a two-way road onto a four-lane highway: turn before reaching the "
        "{{c1::center of the intersection}}.",
    ),
    ch4(
        "yellow",
        STOP,
        "Stop for a yellow after green unless you're {{c1::too close to stop safely}}.",
    ),
    ch4(
        "rr.distance",
        "Railroad crossings",
        "With flashing lights, bells, or gates, stop at least {{c1::15 feet}} from the crossing.",
    ),
    ch4(
        "rr.always",
        "Railroad crossings",
        "School buses, buses, and vehicles carrying {{c1::hazardous materials}} must "
        "{{c2::always}} stop.",
    ),
    ch4(
        "bus.distance",
        "School buses",
        "Stop at least {{c1::25 feet}} away on a two-lane road, a highway whose lanes are only "
        "separated by lines, or a private road.",
    ),
    ch4("bus.pass", "School buses", "You may then pass at no more than {{c1::10 mph}}."),
    ch4(
        "ice-cream",
        "Ice cream trucks",
        "Stop, then pass the truck at no more than {{c1::15 mph}}.",
    ),
    ch4(
        "emergency",
        "Emergency vehicles",
        "Yield when an emergency vehicle sounds a siren or flashes {{c1::red and/or blue}} lights.",
    ),
    ch4("move-over", "Move Over law", "Fine: {{c1::$100}} to {{c2::$500}}."),
]

# -- Chapter 5: Defensive driving --------------------------------------------

ch5 = chapter("Ch5-Defensive")
FOLLOW = "Following distance (car lengths)"
WEATHER = "Weather and visibility"

CH5 = [
    ch5(
        "prevent",
        "Preventing a crash",
        "Be {{c1::alert}}, be {{c2::prepared}}, act {{c3::in time}}.",
    ),
    ch5(
        "distraction-types",
        "Distractions",
        "The four types of distraction: {{c1::visual}}, {{c2::manual}}, {{c3::cognitive}}, "
        "{{c4::auditory}}.",
    ),
    ch5(
        "hands-free",
        "Distractions",
        "A phone call {{c1::is}} a distraction even when hands-free.",
    ),
    ch5(
        "maggies-law",
        "Drowsy driving",
        "{{c1::Maggie's Law}} (June 2003) makes it illegal to knowingly drive while impaired by "
        "{{c2::lack of sleep}}.",
    ),
    ch5("tailgating", "Following distance", "Following too closely is {{c1::tailgating}}."),
    ch5(
        "three-second",
        "Following distance",
        "Stay at least {{c1::3 seconds}} behind, counted as the car ahead passes a fixed object.",
    ),
    ch5(
        "stopping-distance",
        "Stopping distance",
        "Stopping distance = {{c1::perception}} + {{c2::reaction}} + {{c3::braking}} distance.",
    ),
    ch5(
        "fd.20",
        FOLLOW,
        "At 20 mph: ideal {{c1::2}}, wet {{c2::4}}, snow {{c3::6}}, ice {{c4::12}}.",
    ),
    ch5("fd.50", FOLLOW, "At 50 mph: ideal {{c1::5}}, wet {{c2::10}}."),
    ch5("lane-change", "Changing lanes", "Signal {{c1::every}} lane change."),
    ch5("being-passed", "Being passed", "Stay in your lane and {{c1::slow down}}."),
    ch5(
        "rain",
        WEATHER,
        "Roads are most dangerous within the first {{c1::few minutes}} of rain.",
    ),
    ch5("hydroplane", WEATHER, "Hydroplaning can start at about {{c1::35 mph}}."),
    ch5("snow", WEATHER, "Clear snow and ice from the {{c1::entire vehicle}} before driving."),
    ch5("fog", WEATHER, "In fog, use {{c1::low}} beams, plus fog lights if you have them."),
    ch5(
        "night",
        WEATHER,
        "At night, drive within the range of your {{c1::headlights}}.",
    ),
    ch5(
        "visibility",
        WEATHER,
        "Headlights must be on whenever visibility is under {{c1::500 feet}}.",
    ),
    ch5(
        "wipers",
        WEATHER,
        "NJ law: headlights must be on whenever the {{c1::windshield wipers}} are on.",
    ),
]


class DriversEdCh1to5(Deck):
    deck_name = "School::Driver's Ed::NJ Manual Ch 1-5"
    model_name = "ankitron::Cloze with topic"

    notes = InlineSource(CH1 + CH2 + CH3 + CH4 + CH5)

    note_id = notes.Field("id", pk=PKStrategy.FIELD_VALUE, internal=True)
    chapter = notes.Field("chapter", internal=True)
    topic = notes.Field("topic")
    text = notes.Field("text", kind=FieldKind.CLOZE)
    extra = notes.Field("extra")

    tags = ["drivers-ed", Tag.from_field(chapter, prefix="DriversEd")]

    css = """\
.card {
  font-family: Georgia, serif;
  font-size: 22px;
  text-align: center;
  color: #333;
  background: #fffef5;
  padding: 20px;
  line-height: 1.45;
}

.topic {
  font-size: 14px;
  color: #888;
  font-style: italic;
  margin-bottom: 14px;
}

.cloze {
  font-weight: bold;
  color: #2a7b3f;
}

.extra {
  font-size: 15px;
  color: #777;
  margin-top: 14px;
  border-top: 1px dashed #ccc;
  padding-top: 10px;
}
"""

    class Cloze(Card):
        front = '<div class="topic">{{topic}}</div>{{cloze:text}}'
        back = (
            '<div class="topic">{{topic}}</div>{{cloze:text}}'
            '{{#extra}}<div class="extra">{{extra}}</div>{{/extra}}'
        )
