import re

from banal import as_bool
from followthemoney import registry
from lxml import etree
from lxml.etree import _Element as Element
from prefixdate import parse_parts
from rigour.langs import iso_639_alpha3

from zavod import Context, Entity
from zavod import helpers as h

# e.g. FDLR-FOCA is led by i“Lieutenant-General” Gaston Iyamuremye, alias Rumuli
#      or Victor Byiringiro and “General” Pacifique Ntawunguka, alias Omegam.
REGEX_LEADER_ALIAS = re.compile(r"led by .+ alias")

# position and title are split like this, and currently they're up to (c)
LETTER_SPLITS = ["(a)", "(b)", "(c)", "(d)", "(e)"]


def parse_country(node: Element) -> str | None:
    description = node.get("countryDescription")
    if description == "UNKNOWN":
        return None
    code = registry.country.clean(description)
    if code is not None:
        return code
    code = node.get("countryIso2Code")
    if code == "CS":
        return "RS"
    return code


def parse_address(context: Context, el: Element) -> Entity | None:
    country = el.get("countryDescription")
    if country == "UNKNOWN":
        country = None
    zip_code = el.get("zipCode")
    # A lookup by property type would also match the region of other addresses.
    zip_result = context.lookup("zip_code", zip_code)
    if zip_result is not None:
        zip_code = zip_result.value
    return h.make_address(
        context,
        street=el.get("street"),
        po_box=el.get("poBox"),
        city=el.get("city"),
        place=el.get("place"),
        postal_code=zip_code,
        region=el.get("region"),
        country=country,
        country_code=parse_country(el),
    )


def parse_sanctions(
    context: Context,
    entity: Entity,
    entry: Element,
    program_attrib: str = "programme",
) -> None:
    regulations = entry.findall("./regulation")
    """
    Args:
        program_attrib: Optional XML attribute name to use instead of 'programme'
                        for extracting the program key. Used when different EU
                        datasets use different attribute names for the same data.
                        (e.g. "eu_travel_bans" uses "numberTitle" instead of "programme".)
    """
    # if len(regulations) == 0:
    #     context.log.warning(
    #         "No regulations on entity",
    #         entity=entity,
    #         regulations=len(regulations),
    #     )

    for regulation in regulations:
        url = regulation.findtext("./publicationUrl")
        assert url is not None, etree.tostring(regulation)
        source_program_key = regulation.get(program_attrib)

        sanction = h.make_sanction(
            context,
            entity,
            program_name=source_program_key,
            # Map the source program key to the OpenSanctions program key using a lookup (e.g. BE -> BE-FOD-NAT)
            source_program_key=source_program_key,
            program_key=(
                h.lookup_sanction_program_key(context, source_program_key)
                if source_program_key
                else None
            ),
            # The regulation URL changes with every amendment, the regime doesn't.
            # Travel ban regulations carry no programme, only the decision title.
            key=source_program_key or regulation.get("numberTitle"),
        )
        sanction.set("sourceUrl", url)
        sanction.add("reason", regulation.get("numberTitle"))

        sanction.add("startDate", entry.get("designationDate"))
        # <regulation> is the latest act touching the entry; each sub-element's
        # regulationSummary names the act that introduced it.
        acts = [s.get("publicationDate") for s in entry.iter("regulationSummary")]
        acts.append(regulation.get("publicationDate"))
        listed = min((a for a in acts if a is not None), default=None)
        sanction.add("listingDate", listed)
        if not sanction.has("startDate") and listed == regulation.get(
            "publicationDate"
        ):
            # <regulation> is still the act that listed the entry.
            sanction.add("startDate", regulation.get("entryIntoForceDate"))
        sanction.add("modifiedAt", regulation.get("publicationDate"))
        sanction.add("unscId", entry.get("unitedNationId"))
        sanction.add("authorityId", entry.get("euReferenceNumber"))

        key = entry.get("euReferenceNumber")
        # The export reorders sibling elements between runs.
        checksum = h.xml_node_sorted_hash(entry) if key is not None else None
        h.finalize_sanction(context, sanction, key=key, checksum=checksum)
        context.emit(sanction)


def parse_entry(context: Context, entry: Element) -> None:
    eu_ref = entry.get("euReferenceNumber")
    if eu_ref is not None:
        entity_id = context.make_slug(eu_ref, prefix="eu-fsf")
    else:
        entity_id = context.make_slug("logical", entry.get("logicalId"))

    subject_type = entry.find("./subjectType")
    if subject_type is None:
        context.log.warning("Unknown subject type", entry=entry)
        return
    schema = context.lookup_value("subject_type", subject_type.get("code"))
    if schema is None:
        context.log.warning("Unknown subject type", type=subject_type)
        return
    schema = context.lookup_value("schema_override", entity_id, schema)
    if schema is None:
        context.log.warning("Broken schema override", entity_id=entity_id)
        return

    entity = context.make(schema)
    entity.id = entity_id
    entity.add("notes", h.clean_note(entry.findtext("./remark")))
    entity.add("topics", "sanction")
    parse_sanctions(context, entity, entry)
    # context.inspect(entry)

    name_el_to_lang: dict[Element, str | None] = {}
    for name_el in entry.findall("./nameAlias"):
        raw_lang = name_el.get("nameLanguage")
        lang = iso_639_alpha3(raw_lang) if raw_lang else None
        if lang is None and raw_lang is not None and len(raw_lang):
            context.log.warning("Unknown language", lang=raw_lang)
            continue

        name_el_to_lang[name_el] = lang

    original = h.Names()
    for name, lang in name_el_to_lang.items():
        name_prop = "name"

        # Often there will be translations of organization names to every EU language under the sun,
        # and those can feature less prominently when we have geopolitically-interesting languages.
        interesting_languages = {None, "eng", "zho", "rus", "fas", "ara"}
        # If we have at least one name in English/Chinese/Russian/Farsi/Arabic or with no language tag,
        # put the interesting language names in `name` and other languages in `alias`.
        # Otherwise leave them all in name.
        if len(set(name_el_to_lang.values()) & interesting_languages) > 0:
            if lang not in interesting_languages:
                name_prop = "alias"

        # Let the EU's weak alias decisions override our language logic

        is_weak = not as_bool(name.get("strong"))
        remark = name.findtext("./remark")
        if remark is not None:
            lremark = remark.lower()
            if "low quality" in lremark or "lo quality" in lremark:
                is_weak = True
                remark = None
            elif (
                "ood quality" in lremark
                or "god quality" in lremark
                or "high quality" in lremark
            ):
                remark = None
            elif "quality" in lremark:
                context.log.warning("Unknown quality", remark=remark)
            elif REGEX_LEADER_ALIAS.search(lremark):
                pass
            elif "alias" in lremark:
                context.log.warning("Unknown alias remark", remark=remark)
            entity.add("notes", remark, quiet=True)

        full_name = name.get("wholeName")
        first_name = name.get("firstName")
        middle_name = name.get("middleName")
        last_name = name.get("lastName")
        if not full_name and (first_name and last_name):
            # Currently full_name always exists with first and last, but just make sure.
            full_name = h.make_name(
                full=full_name,
                first_name=first_name,
                middle_name=middle_name,
                last_name=last_name,
            )

        if is_weak:
            name_prop = "weakAlias"
        else:
            entity.add("firstName", first_name, quiet=True, lang=lang)
            entity.add("middleName", middle_name, quiet=True, lang=lang)
            entity.add("lastName", last_name, quiet=True, lang=lang)

        original.add(name_prop, full_name, lang=lang)

        # split "(a) Mullah, (b) Maulavi" into ["Mullah", "Maulavi"]
        titles = [
            t.strip(", ") for t in h.multi_split(name.get("title", ""), LETTER_SPLITS)
        ]
        entity.add("title", titles, quiet=True, lang=lang)
        if entity.schema.is_a("Person"):
            positions = [
                t.strip(", ")
                for t in h.multi_split(name.get("function", ""), LETTER_SPLITS)
            ]
            entity.add("position", positions, lang=lang)
        else:
            # Notes will also have LETTER_SPLITS, but there isn't really any value in splitting them
            entity.add("notes", name.get("function"), lang=lang)
        entity.add("gender", name.get("gender"), quiet=True, lang=lang)

    # Apply after looping over name language elements in the source
    # and adding each real name to 'original'.
    h.apply_reviewed_names(context, entity, original=original)

    for node in entry.findall("./identification"):
        doc_type = node.get("identificationTypeCode")
        country = parse_country(node)
        latin_number = node.get("latinNumber")
        number = node.get("number") or latin_number
        result = context.lookup("identification_type", doc_type)
        if result is None:
            context.log.warning(
                "Unknown identification type",
                doc_type=doc_type,
                description=node.get("identificationTypeDescription"),
                number=number,
                country=country,
            )
            continue
        if result.prop is not None:
            entity.add(result.prop, number, quiet=True)
            entity.add(result.prop, latin_number, quiet=True)
            entity.add("country", country, quiet=True)
        if result.schema is not None:
            passport = h.make_identification(
                context,
                entity,
                number=number,
                doc_type=node.get("identificationTypeDescription"),
                authority=node.get("issuedBy"),
                start_date=node.get("issueDate"),
                country=country,
                key=node.get("logicalId"),
            )
            if passport is not None:
                passport.add("number", latin_number)
                for remark_node in node.findall("./remark"):
                    passport.add("summary", remark_node.text)
                context.emit(passport)

    for node in entry.findall("./address"):
        address = parse_address(context, node)
        h.apply_address(context, entity, address)

        for child in node.iterchildren():
            if child.tag in ("regulationSummary"):
                continue
            elif child.tag == "remark":
                entity.add("notes", child.text)
            elif child.tag == "contactInfo":
                res = context.lookup("contact_info", child.get("key"))
                if res is None:
                    context.log.warning("Unknown contact info", node=child)
                else:
                    if res.prop is not None:
                        values = h.multi_split(child.get("value"), [",", ";"])
                        values = [v.strip() for v in values]
                        entity.add(res.prop, values)
            else:
                context.log.warning("Unknown address component", node=child)

    for birth in entry.findall("./birthdate"):
        partialBirth = parse_parts(
            birth.get("year"), birth.get("month"), birth.get("day")
        )
        entity.add("birthDate", birth.get("birthdate"))
        entity.add("birthDate", partialBirth)
        address = parse_address(context, birth)
        if address is not None:
            entity.add("birthPlace", address.get("full"))
            entity.add("country", address.get("country"))

    for node in entry.findall("./citizenship"):
        entity.add("nationality", parse_country(node), quiet=True)

    # context.inspect(entry)
    context.emit(entity)
