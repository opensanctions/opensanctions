# Data review tips:
#
# - Select a value to highlight it in the source.
# - Scroll to the bottom of the source text where other-information normally is.
# - Select each of the extracted values in the source text to verify they're all present
#   in the source.
# - Click outside the extracted value and Ctrl/Cmd+F to search "other-information"
#   (or just use your eyes).
# - Make sure each other-information tag's value is fully extracted if it fits the allowed props,
#   or include_in_notes is true so that the unextracted information is captured in notes.

import lzma
import re
import shutil
from itertools import product
from typing import Literal

from followthemoney.schema import Schema
from followthemoney.types import registry
from followthemoney.util import join_text
from lxml.etree import _Element as Element
from lxml.etree import tostring
from prefixdate import parse_parts
from pydantic import BaseModel, Field

from zavod import Context, Entity
from zavod import helpers as h
from zavod.constants import ORIGIN_INFERRED
from zavod.extract.llm import run_typed_text_prompt
from zavod.stateful.review import (
    TextSourceValue,
    review_extraction,
)

MayStr = str | None
# English program-name and sanctions-set text, keyed by the sanctions-set ssid.
SanctionsSet = tuple[MayStr, MayStr]

UNSC_ID = re.compile(r"^[A-Z]{2}[ie]\.\d{3}$")

SKIP_OLD = {"41406"}
# SECO doesn't date modifications older than the go-live of its sanctions list
# application, so pre-launch listings carry no dates at all.
# Every later amendment is dated, so finalize_sanction(amendments_dated=True) holds.
SECO_LAUNCH_DATE = "2012-11-27"
NAME_QUALITY_WEAK: dict[MayStr, bool] = {"good": False, "low": True}
NAME_TYPE: dict[MayStr, str] = {
    "primary-name": "name",
    "alias": "alias",
    "formerly-known-as": "previousName",
}
NAME_PARTS: dict[MayStr, MayStr] = {
    "title": "title",
    "given-name": "firstName",
    "further-given-name": "firstName",
    "father-name": "fatherName",
    "grand-father-name": "fatherName",
    "family-name": "lastName",
    "maiden-name": "lastName",
    "suffix": "nameSuffix",
    "tribal-name": "weakAlias",
    "whole-name": None,
    "other": None,
}

PropertyName = Literal[
    "email",
    "phone",
    "website",
    "innCode",
    "ogrnCode",
    "kppCode",
    "taxNumber",
    "imoNumber",
    "okpoCode",
    "passportNumber",
    "uscCode",
    "swiftBic",
    "registrationNumber",
    "idNumber",
    "incorporationDate",
    "dissolutionDate",
    "address",
    "country",
    "position",
    "birthPlace",
    "birthDate",
    "gender",
    "legalForm",
]


class SimpleValue(BaseModel):
    property: PropertyName
    value: str


class RelatedEntity(BaseModel):
    # I haven't added Ownership here because getting the directionality
    # (asset/owner props) right is more important than other relationships
    # and adds complexity.
    relationship_schema: Literal["Family", "UnknownLink"]
    related_entity_name: list[str]
    relationship: str | None = None


class OtherInfo(BaseModel):
    simple_values: list[SimpleValue] = []
    related_entities: list[RelatedEntity] = []
    include_in_notes: bool = Field(
        description="If True, the original value will be included in notes.",
        default=False,
    )


# gpt-4o keeps extracting dissolution date from
# > Travel ban according to article 3 paragraph 1 and financial sanctions
# > according to article 1 do not apply until 15 March 2016.
# It also keenly creates lots of entries no matter how many ways I tell it not to.
# gpt-4.1-mini was hallucinating values.
# gpt-4o-mini was filling in Unknown for props not in the data.
# gpt-5 is very slow as at 2026-01-05.
# gpt-5-mini is a bit slow but it seems to hallucinate less than gpt-4o or gpt-4o-mini.
LLM_VERSION = "openai:gpt-6.2-sol"
PROMPT = """
The attached text is the XML of an international
financial sanctions entry about an entity type of {schema}.

Extract values from ONLY the <other-information> tags in this XML according to the following instructions.

The other tags may be used to make sense of the context of the other-information text and
associate it with the appropriate part of the extraction schema, and determine whether the
other-information text is actually relevant to the subject entity.

If we don't extract all the information in the text to structured data, set `include_in_notes` to `true`.

- Extract simple values representing the properties described below and return in
  the 'simple_values' array.
- Only include entries for properties applicable to the data.
- NEVER make SimpleValue entries with empty/blank/unknown/not applicable values, or make placeholder entries.
- Include multiple values as distinct entries in the simple_values array rather than
  a single entry with comma-separated values.
- It's ok to extract nothing and leave the fields empty/null.
- Include ONLY the values that are present in the other-information text.
- NEVER infer, assume, or generate values that are not directly stated in the other-information text.

SimpleValue properties:

For dates, include only as much precision as is in the data - just YYYY or YYYY-MM is fine.

Only when indicated to be the following kind of identifier:
  - uscCode: Unified Social Credit
  - innCode: INN number
  - ogrnCode: OGRN number
  - kppCode: KPP number
  - imoNumber: IMO number for a vessel or company
  - swiftBic: Swift or BIC identifier

Only when indicated to be this kind of identifier and not one of the above more specific types:
  - taxNumber: Tax number
  - registrationNumber: Company registration number
  - idNumber: personal identification numbers

Other properties:
  - email: For email addresses listed in the text.
  - phone: For phone numbers listed in the text.
  - website: For website URLs listed in the text. Use this for their website, not for
    additional information links about the subject entity.
  - incorporationDate and dissolutionDate are ONLY for company registration or dissolution.
    Do NOT use these for other dates like travel ban periods.
  - legalForm: e.g. Joint Stock Company - precisely as written in the text.
  - address: include whatever level of geographic detail is available, even if it's just
    a city and/or state. For example, if a city and state is included in parentheses
    like in "Company X (Moscow, Russia)" extract "Moscow, Russia" as the address.
  - country: Any country mentioned in the text associated with the subject.

  Properties only to be used when the subject entity is a Person:
    - birthPlace: Place of birth, sometimes written as POB.
    - birthDate: Date of birth of a Person subject, sometimes written as DOB.
      If a range is given, create one entry for the start, and one for the end.
      Don't add an age like "Approximately 45 years old" as a birthDate.
    - position:
      - This is for appointed/elected positions only, so skip "shareholder" relationships.
      - Include positions prefixed with "Former", including the prefix.
      - Include positions like rank and committee membership.
      - Don't include detail about the entity where the position is held beyond
        its name and geographic scope or jurisdiction
      - Do include the company name in the position if it is simply part of the role,
        e.g. "Managing Director of OOO Bergia Group"

  Extract related entities and return in the related_entities array.
  This is e.g. for named family members of the subject if the subject is a Person.
  Also for associated companies, e.g. parent/subsidiary companies, or company ownership.
  Do not use this for employee/employer relationships, basic shareholders, or any other information.

  - relationship_schema should only be Family for familial relationships between people,
    otherwise use UnknownLink.
  - related_entity_name is the name or names of one related entity.
    Use distinct RelatedEntity entries for each related entity.
  - relationship - This should be a short string defining the relationship between
    the sanctioned entity and the named related entity. ONLY provide a value if
    an exact string from the text can be used to define the relationship, otherwise
    make this `null`.

  Don't extract notes about the existence of more information like "UN Notice Web Link Available"
  as the value of any property or related entity.
"""


def parse_address(node: Element) -> dict[str, str]:
    address = {
        "remarks": node.findtext("./remark"),
        "co": node.findtext("./c-o"),
        "location": node.findtext("./location"),
        "address-details": node.findtext("./address-details"),
        "p-o-box": node.findtext("./p-o-box"),
        "zip-code": node.findtext("./zip-code"),
        "area": node.findtext("./area"),
        "country": node.findtext("./country"),
    }
    return {k: v for (k, v) in address.items() if v is not None}


def compose_address(
    context: Context,
    entity: Entity,
    place: dict[str, str] | None,
    el: Element,
    country_prop: str = "country",
) -> Entity | None:
    addr: dict[str, str] = dict(place) if place is not None else {}

    addr.update(parse_address(el))
    entity.add(country_prop, addr.get("country"))
    po_box = addr.get("p-o-box")
    if po_box is not None:
        po_box = f"P.O. Box {po_box}"
    return h.make_address(
        context,
        remarks=addr.get("remarks"),
        summary=addr.get("co"),
        street=addr.get("address-details"),
        city=addr.get("location"),
        po_box=po_box,
        postal_code=addr.get("zip-code"),
        region=addr.get("area"),
        country=addr.get("country"),
    )


def parse_name(context: Context, entity: Entity, node: Element, is_main: bool) -> None:
    # verification:
    # al-Nu'Aymi   - in full name
    # Lutsky   - Lutsky Ihar Uladzimiravich as primary name

    name_prop = NAME_TYPE[node.get("name-type")]
    # The primary name of a secondary identity is another name the target uses.
    if name_prop == "name" and not is_main:
        name_prop = "alias"
    is_weak = NAME_QUALITY_WEAK[node.get("quality")]
    if is_weak:
        name_prop = "weakAlias"

    max_order: int = 0
    parts: list[tuple[str, MayStr, MayStr, int, str]] = []
    for part_node in node.findall("./name-part"):
        part_type = part_node.get("name-part-type")
        order_str = part_node.get("order")
        assert order_str is not None and part_type is not None
        order = int(order_str)
        max_order = max(order, max_order)
        value = part_node.findtext("./value")
        if value is None:
            continue
        parts.append((part_type, None, None, order, value))

        for spelling in part_node.findall("./spelling-variant"):
            lang = registry.language.clean(spelling.get("lang"))
            script = spelling.get("script")
            if spelling.text is None:
                continue
            parts.append((part_type, lang, script, order, spelling.text))

    ordered: dict[tuple[MayStr, MayStr], dict[int, list[MayStr]]] = {}
    for part_type, lang, script, order, value in parts:
        # Begin building whole names:
        cult = (lang, script)
        if cult not in ordered:
            ordered[cult] = {}
        if order not in ordered[cult]:
            ordered[cult][order] = []
        if part_type == "title":
            ordered[cult][order].append(None)
        else:
            ordered[cult][order].append(value)

        if part_type not in NAME_PARTS:
            context.log.warn("Unknown name part", part_type=part_type)
            continue
        part_prop = NAME_PARTS[part_type]
        if part_type == "whole-name":
            part_prop = name_prop
        if part_prop == "name" and lang is not None:
            part_prop = "alias"
        if part_prop is not None:
            entity.add(part_prop, value, lang=lang, quiet=True)

    for (lang, script), ords in ordered.items():
        whole_parts: list[list[MayStr]] = []
        for order in range(1, max_order + 1):
            values = ords.get(order, ordered[(None, None)][order])
            whole_parts.append(values)

        for prod in product(*whole_parts):
            whole_name = join_text(*prod)
            full_prop = name_prop
            if full_prop == "name" and lang is not None:
                full_prop = "alias"
            entity.add(full_prop, whole_name, lang=lang)


def issuer_country(doc: Element) -> str | None:
    issuer = doc.find("./issuer")
    if issuer is None:
        return None
    code = issuer.get("code")
    return code if code is not None else issuer.text


def parse_identity(
    context: Context,
    entity: Entity,
    node: Element,
    places: dict[str | None, dict[str, str]],
) -> None:
    main = node.get("main")
    if main not in ("true", "false"):
        raise ValueError(f"Unexpected identity main flag: {main!r}")
    for name in node.findall(".//name"):
        parse_name(context, entity, name, main == "true")

    for address_node in node.findall(".//address"):
        place = places.get(address_node.get("place-id"))
        address = compose_address(context, entity, place, address_node)
        h.apply_address(context, entity, address)

    for bday in node.findall(".//day-month-year"):
        bval = parse_parts(bday.get("year"), bday.get("month"), bday.get("day"))
        if entity.schema.is_a("Person"):
            entity.add("birthDate", bval)
        else:
            entity.add("incorporationDate", bval)

    for nationality in node.findall(".//nationality"):
        country = nationality.find("./country")
        if country is not None:
            entity.add("nationality", country.get("iso-code"))
            entity.add("nationality", country.text)

    for bplace in node.findall(".//place-of-birth"):
        place = places.get(bplace.get("place-id"))
        address = compose_address(
            context, entity, place, bplace, country_prop="birthCountry"
        )
        if address is not None:
            entity.add("birthPlace", address.get("full"))

    for doc in node.findall(".//identification-document"):
        type_ = doc.get("document-type")
        is_passport = type_ in ("passport", "diplomatic-passport")
        passport = h.make_identification(
            context,
            entity,
            number=doc.findtext("./number"),
            doc_type=type_,
            country=issuer_country(doc),
            summary=doc.findtext("./remark"),
            start_date=doc.findtext("./date-of-issue"),
            end_date=doc.findtext("./expiry-date"),
            key=doc.get("ssid"),
            passport=is_passport,
        )
        if passport is not None:
            context.emit(passport)


def relation_range(rel: Entity, prop_name: str) -> Schema:
    """The schema an entity referenced by the given relationship property must have."""
    prop = rel.schema.get(prop_name)
    if prop is None or prop.range is None:
        raise ValueError(f"Not an entity property: {rel.schema.name}:{prop_name}")
    return prop.range


def make_related_entities(
    context: Context, entity: Entity, relationship: RelatedEntity
) -> list[Entity]:
    res = context.lookup("relations", relationship.relationship_schema)
    if res is None:
        context.log.warning(
            "Unknown relationship schema",
            schema=relationship.relationship_schema,
            source=entity,
        )
        return []

    rel = context.make(relationship.relationship_schema)
    source_range = relation_range(rel, res.source)
    if not entity.schema.is_a(source_range):
        # e.g. the model claiming a family relationship for a company.
        context.log.warning(
            "Relationship doesn't apply to the subject entity",
            schema=relationship.relationship_schema,
            expected=source_range.name,
            source=entity,
        )
        return []

    # Family:relative must be a Person. Where the range is too abstract to emit
    # (UnknownLink:object is a Thing), fall back to LegalEntity.
    target_range = relation_range(rel, res.target)
    other = context.make(
        target_range if target_range.is_a("LegalEntity") else "LegalEntity"
    )
    other.id = context.make_id(*relationship.related_entity_name)
    other.add("name", relationship.related_entity_name)

    rel.id = context.make_id(entity.id, relationship.relationship, other.id)
    rel.add(res.text, relationship.relationship)
    rel.add(res.source, entity.id)
    rel.add(res.target, other.id)

    return [rel, other]


def crawl_other_info(
    context: Context, entity_ssid: str, entity: Entity, node: Element
) -> None:
    related_entities = []
    others = node.findall("./other-information")
    other_strings = [o.text for o in others if o.text is not None and o.text.strip()]
    if len(other_strings) == 0:
        return
    node_xml = tostring(node, encoding="unicode", pretty_print=True)
    # We use the full entity XML as source value because the entity name,
    # type, and other fields make it easier to tell whether text in other-information is
    # about the entity or about a related entity, e.g. giving context to
    # the weapons-manufacturing company which the owner or CEO is being
    # sanctioned for, but not describing the person themselves.
    source_value = TextSourceValue(
        key_parts=entity_ssid, label="other-information", text=node_xml
    )
    prompt = PROMPT.format(schema=entity.schema.name)
    extraction = run_typed_text_prompt(
        context,
        prompt,
        source_value.value_string,
        OtherInfo,
        model=LLM_VERSION,
        max_tokens=6000,
    )
    review = review_extraction(
        context=context,
        source_value=source_value,
        original_extraction=extraction,
        origin=LLM_VERSION,
    )
    review.link_entity(context, entity)

    add_to_notes = False
    if review.accepted:
        for simple_val in review.extracted_data.simple_values:
            prop = entity.schema.get(simple_val.property)
            if prop is not None:
                if prop.type == registry.date:
                    h.apply_date(entity, simple_val.property, simple_val.value)
                    continue
                entity.add(
                    simple_val.property,
                    simple_val.value,
                    original_value="\n".join(other_strings),
                    origin=review.origin,
                )
            else:
                if simple_val.property == "imoNumber":
                    # If the target wasn't explicitly a vessel, skip the IMO because
                    # it might be of a vessel related to the company, and not the target's IMO.
                    # <justification ssid="10301">IRISL front company...
                    #     It is the registered owner of a vessel owned by IRISL or an IRISL affiliate.
                    # </justification>
                    # <relation ssid="21013" target-id="9702" relation-type="related-to"></relation>
                    # <other-information ssid="10302">No C 38181; IMO number of the vessel: 9387803.</other-information>
                    add_to_notes = True
                    continue
                if simple_val.property == "kppCode":
                    entity.add_cast("Company", "kppCode", simple_val.value)
                    continue
                context.log.warning(
                    "Unknown property for schema",
                    property=simple_val.property,
                    schema=entity.schema.name,
                    string=node_xml,
                    id=entity.id,
                )
        for relationship in review.extracted_data.related_entities:
            related_entities.extend(
                make_related_entities(context, entity, relationship)
            )
    if add_to_notes or not review.accepted or review.extracted_data.include_in_notes:
        for other in others:
            entity.add("notes", h.clean_note(other.text))

    for related_entity in related_entities:
        context.emit(related_entity)


def parse_entry(
    context: Context,
    target: Element,
    sets: dict[str, SanctionsSet],
    places: dict[str | None, dict[str, str]],
) -> None:
    entity = context.make("LegalEntity")
    entity_ssid = target.get("ssid")
    if entity_ssid is None:
        context.log.error("No SSID on target", target=target)
        return
    if entity_ssid in SKIP_OLD:
        context.log.info("Skipping old entry", ssid=entity_ssid)
        return
    node = target.find("./entity")
    if node is None:
        node = target.find("./individual")
        entity = context.make("Person")
    if node is None:
        node = target.find("./object")
        if node is None:
            context.log.error("No target", target=target)
            return
        object_type = node.get("object-type")
        if object_type != "vessel":
            context.log.warning(
                "Unknown target type", target=target, object_type=object_type
            )
        entity = context.make("Vessel")

    entity.id = context.make_slug(entity_ssid)
    entity.add("gender", node.get("sex"), quiet=True)

    ssid = target.get("sanctions-set-id")
    if ssid is None:
        ssid = target.findtext("./sanctions-set-id")

    program_name, set_text = sets.get(ssid, (None, None)) if ssid else (None, None)
    sanction = h.make_sanction(
        context,
        entity,
        program_name=program_name,
        source_program_key=program_name,
        program_key=h.lookup_sanction_program_key(context, program_name),
    )
    sanction.add("authorityId", entity_ssid)
    # The articles and annex the target is listed under, naming the measures,
    # e.g. "art. 16 (Financial sanctions), art. 26 (Travel ban) ..., annex 11".
    sanction.add("provisions", set_text)
    last_modification = None
    last_modification_type = None
    dates = set()
    for mod in target.findall("./modification"):
        mod_type = mod.get("modification-type")
        effective_date = mod.get("effective-date")
        if effective_date is not None:
            if last_modification is None or effective_date > last_modification:
                last_modification = effective_date
                last_modification_type = mod_type
        dates.add(mod.get("publication-date"))
        if mod_type == "de-listed":
            sanction.add("endDate", effective_date)
            continue
        if mod_type != "listed":
            continue
        publication_date = mod.get("publication-date")
        if (
            mod.get("enactment-date") is None
            and publication_date is None
            and effective_date is None
        ):
            sanction.add("listingDate", SECO_LAUNCH_DATE, origin=ORIGIN_INFERRED)
            sanction.add("startDate", SECO_LAUNCH_DATE, origin=ORIGIN_INFERRED)
        else:
            sanction.add("listingDate", publication_date)
            sanction.add("startDate", effective_date)
    sanction.add("modifiedAt", list(dates))

    if last_modification_type == "de-listed":
        return
    entity.add("topics", "sanction")

    # Besides UN reference numbers, foreign-identifier holds the entry's
    # number in an ordinance annex, e.g. "123." or "I.47.I.1." for Iran.
    foreign_id = target.findtext("./foreign-identifier")
    if foreign_id is not None and UNSC_ID.match(foreign_id):
        sanction.add("unscId", foreign_id)
    else:
        sanction.add("recordId", foreign_id)

    justifications: list[tuple[str, str]] = []
    for justification in node.findall("./justification"):
        just_ssid = justification.get("ssid")
        if just_ssid is not None and justification.text is not None:
            justifications.append((just_ssid, justification.text))

    reasons = [n for (s, n) in sorted(justifications)]
    sanction.add("reason", h.clean_note("\n\n".join(reasons)))

    crawl_other_info(context, entity_ssid, entity, node)

    for relation in node.findall("./relation"):
        rel_type = relation.get("relation-type")
        target_id = context.make_slug(relation.get("target-id"))
        res = context.lookup("relations", rel_type)
        if res is None:
            context.log.warning(
                "Unknown relationship type",
                type=rel_type,
                source=entity,
                target=target_id,
            )
            continue

        rel = context.make(res.schema)
        rel.id = context.make_slug(relation.get("ssid"), rel_type)
        rel.add(res.source, entity.id)
        rel.add(res.target, target_id)
        rel.add(res.text, rel_type)

        source_prop = rel.schema.get(res.source)
        if source_prop is not None and source_prop.range is not None:
            entity.add_schema(source_prop.range)
        context.emit(rel)

    for identity in node.findall("./identity"):
        parse_identity(context, entity, identity, places)

    context.emit(entity)
    h.finalize_sanction(context, sanction, amendments_dated=True)
    context.emit(sanction)


def crawl(context: Context) -> None:
    path = context.fetch_resource("source.xml", context.data_url)
    # The XML is highly repetitive: xz shrinks it to about 4% of its size.
    archive_path = context.get_resource_path("source.xml.xz")
    with open(path, "rb") as source, lzma.open(archive_path, "wb") as archive:
        shutil.copyfileobj(source, archive)
    context.export_resource(
        archive_path, "application/x-xz", title=context.SOURCE_TITLE
    )

    doc = context.parse_resource_xml(path)
    root = doc.getroot()
    assert root is not None

    sets: dict[str, SanctionsSet] = {}
    for sanc in doc.findall(".//sanctions-program"):
        sanc_set = sanc.find('./sanctions-set[@lang="eng"]')
        if sanc_set is None:
            context.log.warning("No sanctions-set", program=sanc)
            continue
        ssid = sanc_set.get("ssid")
        if ssid is None:
            continue
        program_name = sanc.findtext('./program-name[@lang="eng"]')
        sets[ssid] = (program_name, sanc_set.text)

    places = {}
    for place in doc.findall(".//place"):
        places[place.get("ssid")] = parse_address(place)

    for idx, target in enumerate(doc.findall("./target")):
        parse_entry(context, target, sets, places)

        # Flush more frequently than we normally would to cache LLM queries
        # before we get restarted (e.g. getting evicted and restarted).
        if idx > 0 and idx % 100 == 0:
            context.flush()

    # assert_all_accepted(context, raise_on_unaccepted=False)
