from datetime import datetime

from followthemoney import registry
from nomenklatura.wikidata import Item, WikidataClient, Claim
from nomenklatura.wikidata.value import clean_wikidata_name
from rigour.langs import MULTI_LANG
from rigour.territories import get_territory, get_territory_by_qid
from rigour.time import iso_datetime

from zavod import Context, Entity
from zavod import helpers as h
from zavod.constants import ORIGIN_INFERRED
from zavod.shed.trans import translate_position_name
from zavod.shed.wikidata.client import WIKIDATA_QUERY_CACHE
from zavod.util import LangText
from zavod.stateful.positions import categorise, categorise_many
from zavod.shed.wikidata.country import (
    POSITION_ABOLISHED_CUTOFF,
    is_historical_country,
    item_countries,
)
from zavod.shed.wikidata.igo import INTL_ORGS, IntlOrg


POSITION_BASICS: set[str] = {
    "Q4164871",  # position
    "Q29645880",  # ambassador of a country
    "Q29645886",  # ambassador to a country
    "Q707492",  # military chief of staff
}
SUB_TYPES: dict[str, set[str]] = {
    "Q30185": {"role.pep", "gov.executive", "gov.muni"},  # mayor
    "Q17279032": {"role.pep"},  # elective office
    "Q109862464": {"gov.executive", "gov.muni"},  # lord mayor
    "Q2285706": {"role.pep", "gov.head"},  # head of government
    "Q48352": {"role.pep", "gov.head"},  # head of state
    "Q3099723": {"role.pep", "gov.head"},  # minister-president
    "Q4175034": {"gov.legislative"},  # legislator
    "Q1758037": {"role.pep", "gov.legislative"},  # speaker
    "Q15686806": {"role.pep", "gov.legislative"},  # senator
    "Q486839": {"role.pep", "gov.legislative"},  # member of parliament
    "Q83307": {"role.pep", "gov.executive"},  # minister
    "Q7330070": {"role.pep", "gov.executive"},  # foreign minister
    "Q14212": {"gov.head", "gov.executive"},  # prime minister
    "Q15966511": {"role.pep", "gov.executive", "gov.state"},  # deputy minister
    "Q132050": {"role.pep", "gov.executive"},  # governor
    "Q26204040": {"role.pep", "gov.executive"},  # deputy minister
    "Q46403368": {"role.pep", "gov.national"},  # deputy at the national level
    "Q20086425": {"role.pep", "gov.legislative"},  # shadow minister
    "Q303329": {"role.pep", "gov.legislative"},  # shadow cabinet
    "Q108290289": {"role.pep"},  # senior government officials
    "Q16533": {"gov.judicial"},  # judge
    "Q6635529": {
        "role.pep",
        "gov.executive",
    },  # provincial leader of the People's Republic of China
    "Q3526627": {
        "role.pep",
        "gov.legislative",
        "gov.state",
    },  # member of a Legislative Assembly of India
    "Q117826617": {"role.pep", "gov.judicial"},  # supreme court judge
    "Q55736868": {
        "role.pep",
        "gov.judicial",
        "gov.national",
    },  # national sup court judge
    "Q1501926": {"role.pep", "gov.judicial"},  # attorney general
    "Q3368517": {"role.pep", "gov.judicial"},  # public prosecutor general
    "Q109607046": {"role.pep", "gov.judicial"},  # deputy public prosecutor general
    "Q107363151": {"role.pep", "gov.financial"},  # central bank governor
    "Q1553195": {"role.pep", "pol.party"},  # party leader
    "Q836971": {"pol.party"},  # party secretary
    "Q116182667": {"role.diplo"},  # diplomat
    "Q29645880": {"role.pep", "role.diplo"},  # ambassador of a country
    "Q29645886": {"role.pep", "role.diplo"},  # ambassador to a country
    "Q303618": {"role.diplo"},  # diplomatic rank
    "Q707492": {"role.pep", "gov.national", "gov.security"},  # military chief of staff
    "Q1402561": {"role.pep", "gov.security"},  # military leader
    "Q105079980": {"role.pep", "gov.religion"},  # anglican archbishop
}

# Ancestor classes (matched against the item's own P31/P279 targets and their
# P279 ancestry, not class-level P31s) whose descendants are categorically
# never PEP positions. Exclusion is silent — candidates hit by it never reach
# holder collection or the review UI — so the bar for adding entries is high:
# only classes that are unambiguously non-PEP-conferring belong here. When in
# doubt, leave the candidate to the review workflow, where the decision is
# recorded and reversible.
EXCLUDE_TYPES: set[str] = {
    "Q114962596",  # historical position
    "Q193622",  # order
    "Q60754876",  # grade of an order
    "Q618779",  # award
    "Q13424289",  # honorary title (e.g. "national hero" designations)
    "Q4240305",  # cross
    "Q120560",  # minor basilica?
    "Q2977",  # cathedral
    "Q3320743",  # title of honor
    "Q42603",  # priest
    "Q11773926",  # ecclesiastical occupation
    "Q63187345",  # religious occupation
}

# Types that keep an item in the candidate set even when its ancestry hits
# EXCLUDE_TYPES or misses POSITION_BASICS (allow beats exclude; a reviewed
# position DB row beats both).
ALLOW_TYPES: set[str] = {
    # Members of the College of Cardinals are recognised by the Holy See as
    # PEPs, despite their religious-occupation ancestry:
    "Q45722",  # cardinal
    "Q1729113",  # cardinal-bishop
    "Q2033341",  # cardinal priest
    "Q2361374",  # cardinal-deacon
    "Q19808790",  # Episcopal Co-Prince (joint head of state of Andorra)
    "Q600751",  # prosecutor
    "Q112684029",  # government attorney
    "Q4594605",  # magistrate
    "Q4573805",  # municipal commissioner
    # "Q2994387",  # advisor
}
ALLOW_TYPES.update(SUB_TYPES.keys())

# TEMP: We're starting to include municipal PEPs for specific countries
MUNI_COUNTRIES = {
    # "at",
    "au",
    "be",
    "bg",
    "br",
    "by",
    "ca",
    "ch",
    "cn",
    "co",
    "cy",
    "cz",
    "dk",
    "ee",
    "es",
    "fi",
    "fr",
    "gb",
    "gr",
    "gt",
    "hu",
    "id",
    "ie",
    "il",
    "is",
    "it",
    "jp",
    "ke",
    "kr",
    "lt",
    "lu",
    "lv",
    "mx",
    "ng",
    "ni",
    "nl",
    "no",
    "pl",
    "pt",
    "ro",
    "ru",
    "se",
    "sk",
    "tr",
    "ua",
    "us",
    "ve",
    "za",
}


def _type_targets(item: Item, props: tuple[str, ...]) -> list[str]:
    """Collect an item's target QIDs for the given property list, filtered the
    same way as nomenklatura's `_type_props`: skip claims without a QID and
    ended claims, except that the historical-country class always contributes.
    Deprecated claims are already excluded from `item.claims`."""
    targets: list[str] = []
    for claim in item.claims:
        if claim.property not in props:
            continue
        qid = claim.qid
        if qid is None:
            continue
        if claim.is_ended() and qid != "Q3024240":
            continue
        targets.append(qid)
    return targets


def position_types(client: WikidataClient, item: Item) -> set[str]:
    """The item, its direct P31/P279 targets, and their P279 ancestry.

    Unlike `Item.types`, this does not follow class-level P31 claims above the
    direct targets: a class's own `instance of` must not spread its type (such
    as "title of honor") to every office below it. This is the closure the
    EXCLUDE_TYPES gate tests; allows, position basics and topics keep using
    `Item.types`.

    Ancestors are followed up to six hops from `item` without fetching the
    parents of the sixth hop, like `Item.types`. The walk is cycle-safe: the
    result set is the visited set, so each ancestor is fetched at most once. A
    missing ancestor keeps its QID and contributes no parents, and a redirected
    ancestor keeps the QID that was requested.
    """
    types: set[str] = {item.id}
    frontier = set(_type_targets(item, ("P31", "P279"))) - types
    for _ in range(5):  # fetch hops 1 to 5, which reveals hops 2 to 6
        types.update(frontier)
        parents: set[str] = set()
        for qid in frontier:
            ancestor = client.fetch_item(qid)
            if ancestor is not None:
                parents.update(_type_targets(ancestor, ("P279",)))
        frontier = parents - types
    types.update(frontier)
    return types


def wikidata_position(
    context: Context, client: WikidataClient, item: Item
) -> Entity | None:
    # Precedence: a position DB verdict beats the type-based heuristics below,
    # and ALLOW_TYPES beats EXCLUDE_TYPES. The DB check also runs first so a
    # reviewed-rejected position skips the more expensive work (country
    # lookups, translation).
    existing = categorise_many(context, [item.id])
    if len(existing) > 0 and existing[0].is_pep is False:
        return None
    db_is_pep = len(existing) > 0 and existing[0].is_pep is True

    types = item.types
    if not db_is_pep and types.isdisjoint(ALLOW_TYPES):
        if types.isdisjoint(POSITION_BASICS):
            return None
        if not types.isdisjoint(EXCLUDE_TYPES):
            if not position_types(client, item).isdisjoint(EXCLUDE_TYPES):
                return None

    position = context.make("Position")
    position.id = item.id
    position.add("wikidataId", item.id)

    # Positions at registered international bodies (P2389 "organization
    # directed by the office" / P361 "part of" into INTL_ORGS) carry the
    # registry's pseudo-country instead of their own country claims.
    intl_org: IntlOrg | None = None
    for claim in item.claims:
        if claim.property in ("P2389", "P361") and claim.qid is not None:
            intl_org = INTL_ORGS.get(claim.qid)
            if intl_org is not None:
                break

    for claim in item.claims:
        if intl_org is None:
            if claim.property in ("P1001", "P17", "P27") and claim.qid is not None:
                # Stale associations — ended claims and historical polities —
                # contribute no country, but they don't kill the position: a
                # legacy "P1001: RSFSR" must not hide the current Russian
                # office next to it. Positions belonging *only* to dead states
                # end up country-less and drop at the gate below.
                if claim.is_ended() or is_historical_country(client, claim.qid):
                    continue
                for country in item_countries(client, claim.qid):
                    country.apply(position, "country")

            # jurisdiction:
            if claim.property == "P1001":
                territory = get_territory_by_qid(claim.qid)
                if territory is None or not territory.is_country:
                    claim.text.apply(position, "subnationalArea")

        # inception:
        if claim.property == "P571":
            claim.text.apply(position, "inceptionDate")

        # abolished date:
        if claim.property == "P576":
            claim.text.apply(position, "dissolutionDate")

    # Second round:
    for claim in item.claims:
        # start date:
        if claim.property == "P580" and not position.has("inceptionDate"):
            claim.text.apply(position, "inceptionDate")

        # end date:
        if claim.property == "P582" and not position.has("dissolutionDate"):
            claim.text.apply(position, "dissolutionDate")

    if intl_org is not None:
        position.add("country", intl_org.country)

    # If no explicit country/jurisdiction is found, try to traverse more obscure
    # properties, like capital of, part of, jurisdiction, etc.
    if not position.has("country"):
        for country in item_countries(client, item.id):
            country.apply(position, "country")

    # Skip all positions that cannot be linked to a country — unless a
    # reviewer explicitly marked the position PEP-conferring, which must
    # stay effective as a manual rescue channel for cases the registry and
    # the traversal both miss.
    if not position.has("country") and not db_is_pep:
        return None

    # Positions dissolved before the cutoff are dropped — unless the position
    # DB explicitly marks them as PEP-conferring (living former holders can
    # remain PEPs regardless of when their position was abolished):
    end_date = max(position.get("dissolutionDate"), default=None)
    if end_date is not None and end_date < POSITION_ABOLISHED_CUTOFF and not db_is_pep:
        return None

    if item.label is not None and item.label.text is not None:
        # item.label is picked from the available labels in PREFERRED_WD_LANGS order
        # (English first, then "mul"/multilingual, then the next-best preferred
        # language). English and multilingual labels can be used as-is; anything
        # else is the next-best language Wikidata gave us, and we translate it to
        # English. Picking what to translate may get more complex in the future,
        # but for now translating the next-best pick after English works for us.
        if item.label.lang in ("eng", MULTI_LANG, None):
            item.label.apply(position, "name", clean=clean_wikidata_name)
        else:
            clean_label_text = clean_wikidata_name(item.label.text)
            if clean_label_text is not None and clean_label_text.strip() != "":
                assert item.label.lang is not None
                result = translate_position_name(
                    context,
                    LangText(text=item.label.text, lang=item.label.lang),
                )
                translated = result.get_preferred_language()
                # if for some reason the translation fails, fall back to the original
                if translated is None:
                    item.label.apply(position, "name", clean=clean_wikidata_name)
                else:
                    position.add(
                        "name",
                        translated.text,
                        lang=translated.lang,
                        original_value=item.label.text,
                        origin=result.origin,
                    )

    topics: set[str] = set()
    for sub_type, type_topics in SUB_TYPES.items():
        if sub_type in types:
            topics.update(type_topics)
    if intl_org is not None:
        topics.update(intl_org.topics)

    is_pep: bool | None = "role.pep" in topics
    if intl_org is not None and is_pep is False:
        # International-body positions surface in the review UI as undecided
        # instead of being auto-rejected: registry membership vouches for the
        # org, a human vouches for the position.
        is_pep = None
    topics.discard("role.pep")

    if "gov.state" in topics:
        topics.discard("gov.muni")
    if "gov.national" in topics:
        topics.discard("gov.state")
    if "gov.igo" in topics:
        topics.discard("gov.national")
    # All mayors are also heads of local government, but that looks a bit silly:
    if "gov.muni" in topics:
        topics.discard("gov.head")

    position.add("topics", topics)
    categorisation = categorise(context, position, default_is_pep=is_pep)
    if not categorisation.is_pep:
        return None
    real_topics = set(categorisation.topics)
    real_topics.discard("role.pep")
    if "gov.muni" in real_topics:
        real_topics.discard("gov.head")
        if MUNI_COUNTRIES.isdisjoint(position.countries):
            return None

    position.set("topics", real_topics)
    return position


def position_holders(client: WikidataClient, item: Item) -> dict[str, datetime | None]:
    """Find persons who have held the position defined by `item`, combining the
    inverted lookup on property P39 (position held) with the position item's own
    P1308 (officeholder) claims.

    Returns a dict mapping person QID → schema:dateModified timestamp (ISO 8601);
    the timestamp is None for holders known only via P1308, so their cached item
    expires on the regular schedule instead of being refreshed on change.
    """
    query = f"""
    SELECT ?person ?modifiedAt WHERE {{
        ?person wdt:P39 wd:{item.id} .
        ?person wdt:P31 wd:Q5 .
        ?person schema:dateModified ?modifiedAt .
    }}
    """
    holders: dict[str, datetime | None] = {}
    # Holder lists (and the dateModified values that drive person cache
    # invalidation) change slowly; at 1 day, every crawl re-runs tens of
    # thousands of WDQS queries.
    response = client.query(query, cache_days=WIKIDATA_QUERY_CACHE)
    for result in response.results:
        person_qid = result.plain("person")
        modified_at = result.plain("modifiedAt")
        if person_qid is not None:
            holders[person_qid] = iso_datetime(modified_at)

    for claim in item.claims:
        if claim.property == "P1308" and claim.qid is not None:
            holders.setdefault(claim.qid, None)

    return holders


def wikidata_occupancy(
    context: Context, person: Entity, position: Entity, claim: Claim
) -> Entity | None:
    """Create an Occupancy entity for the given person and position based on the claim,
    which identifies relevant qualifiers."""
    start_date: str | None = None
    for qual in claim.get_qualifier("P580"):
        qual_date = qual.text.text
        if qual_date is not None:
            if start_date is None:
                start_date = qual_date
            else:
                start_date = min(start_date, qual_date)

    end_date: str | None = None
    for qual in claim.get_qualifier("P582"):
        qual_date = qual.text.text
        if qual_date is not None:
            if end_date is None:
                end_date = qual_date
            else:
                end_date = max(end_date, qual_date)

    # Set the key prefix in order to avoid duplicating occupancies for the same
    # position held by the same person across multiple datasets. The choice is
    # somewhat arbitrary, but it avoids a larger delta if we chose "wikidata".
    occupancy = h.make_occupancy(
        context,
        person,
        position,
        no_end_implies_current=False,
        start_date=start_date,
        end_date=end_date,
        key_prefix="wd_peps",
    )

    if occupancy is None:
        return None

    # Wikidata persons frequently lack their own citizenship statement, so we
    # associate confirmed PEPs with the position's country. Diplomatic posts
    # (role.diplo) name the receiving country rather than the person's, and
    # pseudo-countries ("zz", "un", "eu") say nothing about the holder — both
    # are left out.
    if "role.diplo" not in position.get("topics"):
        for country in position.get("country"):
            territory = get_territory(country)
            if territory is None or not territory.is_country:
                continue
            if country not in person.get_type_values(registry.country, matchable=True):
                person.add("country", country, origin=ORIGIN_INFERRED)

    # reference URL:
    for ref in claim.references:
        for snak in ref.get("P854"):
            if snak.text is not None:
                snak.text.apply(occupancy, "sourceUrl")

    # electoral district:
    for qual in claim.get_qualifier("P768"):
        if qual.text is not None:
            qual.text.apply(occupancy, "constituency")

    return occupancy
