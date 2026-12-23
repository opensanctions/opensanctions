from lxml.html import HtmlElement
from pydantic import BaseModel, Field

from zavod import Context, Entity
from zavod import helpers as h
from zavod.extract.llm import DEFAULT_MODEL, run_typed_text_prompt
from zavod.extract.zyte_api import fetch_html
from zavod.stateful.review import (
    TextSourceValue,
    assert_all_accepted,
    review_extraction,
)

# TODO: remove after prod run
# The published IDs of these companies contain row numbers that differ from the list.
PUBLISHED_ROW_NUMBERS = {
    "UAB „Valientė“": "17",
    "UAB „Next Logistic“": "18",
    "UAB „Litproduktai“": "19",
}

# The page also links XML and CSV exports of this list, but they only cover the
# frozen entities themselves, not the sanctioned persons whose ownership or control
# is the basis for the freeze. Those are only published in the HTML table.
OWNERS_LIST_URL = "https://fntt.lrv.lt/lt/tarptautines-finansines-sankcijos/sankcionuotu-asmenu-sarasas/"

PROMPT = """
Extract the sanctioned person or entity described in the attached text, taken from
a Lithuanian list of entities whose property is frozen because a sanctioned person
or entity owns or controls them. The text is in Lithuanian and typically reads like:

  Name (Latin alias), (blr. Belarusian name, rus. Russian name), gim. 1959-01-12;
  susiję asmenys: Person name (rus. Russian name), ...; susiję subjektai: „Entity", ...

or, for an entity:

  JSC „Name" (Latin alias), (rus. Russian name), registracijos numeris: 101482057.

Instructions for specific fields:

  - name: The primary name, which comes before the first parenthesis. If a person's
    given names and family name are separated by a comma, join them with a space.
  - names: Every other name, each as a separate item. Latin-script variants in
    parentheses have no language. Names prefixed with "rus." are Russian (rus) and
    "blr." are Belarusian (bel). Split alternatives such as "Chevtsov / Shevtsov"
    into full names, e.g. "Viktor Arkadievich Chevtsov" and "Viktor Arkadievich
    Shevtsov".
  - registration_number: The value after "registracijos numeris".
  - birth_date: The date after "gim." (born), as YYYY-MM-DD.
  - related_persons: The persons listed after "susiję asmenys" or "susijęs asmuo"
    (related persons). For each, the name is the Latin-script name before the
    parenthesis, and names holds the names in parentheses, with languages as above.
  - related_entities: The entities listed after "susiję subjektai" or "susijęs
    subjektas" (related entities), structured like related_persons.
"""


class NameInLanguage(BaseModel):
    name: str
    lang: str | None = Field(
        default=None,
        description="ISO 639-3 code of the name's language, e.g. rus, bel.",
    )


class RelatedParty(BaseModel):
    name: str = Field(description="Primary name, in Latin script.")
    names: list[NameInLanguage] = Field(
        default=[],
        description=(
            "Other names given in parentheses, e.g. 'rus.' (Russian, rus) or 'blr.' "
            "(Belarusian, bel)."
        ),
    )


class Controller(BaseModel):
    """A sanctioned person or entity whose ownership or control is the basis for
    freezing the listed entity's property."""

    name: str = Field(description="Primary name, in Latin script.")
    names: list[NameInLanguage] = Field(
        default=[],
        description=(
            "Other names: Latin variants in parentheses after the primary name and "
            "names marked by language, e.g. 'rus.' (Russian, rus) or 'blr.' "
            "(Belarusian, bel). List each alternative separately, e.g. "
            "'Chevtsov / Shevtsov' is two names."
        ),
    )
    registration_number: str | None = Field(
        default=None, description="Value after 'registracijos numeris'."
    )
    birth_date: str | None = Field(
        default=None, description="Value after 'gim.', as YYYY-MM-DD."
    )
    related_persons: list[RelatedParty] = Field(
        default=[],
        description="Persons listed after 'susiję asmenys' or 'susijęs asmuo'.",
    )
    related_entities: list[RelatedParty] = Field(
        default=[],
        description="Entities listed after 'susiję subjektai' or 'susijęs subjektas'.",
    )


def emit_link(context: Context, subject: Entity, object: Entity) -> None:
    rel = context.make("UnknownLink")
    rel.id = context.make_id(subject.id, object.id)
    rel.add("subject", subject)
    rel.add("object", object)
    context.emit(rel)


def emit_related(
    context: Context,
    controller: Entity,
    schema: str,
    party: RelatedParty,
    origin: str | None,
) -> None:
    related = context.make(schema)
    related.id = context.make_id(party.name)
    related.add("name", party.name, origin=origin)
    for alias in party.names:
        related.add("alias", alias.name, lang=alias.lang, origin=origin)
    context.emit(related)
    emit_link(context, controller, related)


def crawl_controller(context: Context, item: HtmlElement, company: Entity) -> None:
    text = h.element_text(item)
    # The ID is based on the text before the first parenthesis rather than the
    # extracted name so that it doesn't change when a reviewer edits the name.
    # The page doesn't define the leading asterisk some controllers are marked with.
    raw_name = text.split("(")[0]
    source_value = TextSourceValue(
        key_parts=text,
        label="Sanctioned owner or controller",
        text=text,
        url=OWNERS_LIST_URL,
    )
    extraction = run_typed_text_prompt(
        context,
        prompt=PROMPT,
        string=text,
        response_type=Controller,
    )
    review = review_extraction(
        context,
        source_value=source_value,
        original_extraction=extraction,
        origin=DEFAULT_MODEL,
    )

    if not review.accepted:
        return

    data = review.extracted_data
    entity = context.make("LegalEntity")
    entity.id = context.make_id(raw_name)
    entity.add("name", data.name, origin=review.origin, original_value=text)
    for alias in data.names:
        entity.add("alias", alias.name, lang=alias.lang, origin=review.origin)
    if data.registration_number is not None:
        # registrationNumber is valid on LegalEntity, so add_cast wouldn't upgrade it.
        entity.add_schema("Company")
        entity.add("registrationNumber", data.registration_number, origin=review.origin)
    if data.birth_date is not None:
        entity.add_schema("Person")
        h.apply_date(entity, "birthDate", data.birth_date)
    context.emit(entity)
    emit_link(context, company, entity)

    for party in data.related_persons:
        emit_related(context, entity, "Person", party, review.origin)
    for party in data.related_entities:
        emit_related(context, entity, "LegalEntity", party, review.origin)


def crawl_controllers_list(context: Context) -> None:
    doc = fetch_html(
        context,
        OWNERS_LIST_URL,
        ".//*[contains(text(), 'Subjekto, kuriam taikomos finansinės sankcijos')]",
        cache_days=3,
    )
    table = h.xpath_element(doc, './/div[@class="content-block"]//table')
    # Headers are in <td>, not <th>.
    for row in h.parse_html_table(table, header_tag="td"):
        nr = h.element_text(row.pop("nr"))
        company_name_raw = h.element_text(
            row.pop(
                "subjekto_kuriam_taikomos_finansines_sankcijos_vardas_pavarde_arba_pavadinimas"
            )
        )
        company_name = company_name_raw
        cleaning_props = {}
        if "(" in company_name:
            res = context.lookup("company_name", company_name)
            if res is None:
                context.log.warning(
                    "Company name might need cleaning", name=company_name
                )
            else:
                company_name = res.name
                cleaning_props = res.props
        # Measures are single words (Lėšos, Akcijos, Turtas) separated by <br>.
        measures = h.element_text(row.pop("finansiniu_sankciju_rusis")).split()
        # Title of the legal act establishing the applicable international
        # sanctions and/or restrictive measures
        legal_grounds = h.element_text(
            row.pop(
                "teises_akto_kuriuo_nustatytos_taikomos_tarptautines_sankcijos_ir_arba_ribojamosios_priemones_pavadinimas"
            )
        )
        # Name and identifying data of a natural or legal person who is subject to
        # international sanctions and/or national restrictive measures and whose
        # ownership or control is the basis for the application of such measures
        # to another entity
        controllers = row.pop(
            "fizinio_ar_juridinio_asmens_kuriam_taikomos_tarptautines_sankcijos_ir_arba_nacionalines_ribojamosios_priemones_ir_kurio_nuosavybes_ar_kontroles_pagrindu_tokios_priemones_taikomos_kitam_subjektui_vardas_pavarde_arba_pavadinimas_ir_identifikaciniai_duomenys"
        )

        registration_number = h.element_text(row.pop("identifikacinis_kodas"))

        company = context.make("Company")
        company.id = context.make_slug(company_name_raw, registration_number)
        # TODO: remove after prod run
        published_nr = PUBLISHED_ROW_NUMBERS.get(company_name_raw, nr)
        context.rekey(context.make_slug(published_nr, company_name_raw), company.id)
        company.add("name", company_name, original_value=company_name_raw)
        company.add("registrationNumber", registration_number)
        company.add("topics", "sanction")
        for prop, value in cleaning_props.items():
            company.add(prop, value)

        sanction = h.make_sanction(context, company, program_key="LT-SL")
        sanction.add("provisions", measures, lang="lit")
        sanction.add("program", legal_grounds, lang="lit")
        context.emit(company)
        context.emit(sanction)

        controller_items = h.xpath_elements(controllers, ".//li")
        if len(controller_items) == 0:
            context.log.warning("No controllers found", company=company_name_raw)
        for item in controller_items:
            crawl_controller(context, item, company)

        context.audit_data(row)


def crawl_unsc_1373_list(context: Context) -> None:
    doc = fetch_html(
        context,
        "https://fntt.lrv.lt/lt/tarptautines-finansines-sankcijos/JT-STR-1373-sarasas/",
        ".//*[contains(text(), 'JT ST rezoliucijoje 1373 (2001)')]",
        cache_days=3,
    )
    table = h.xpath_element(doc, './/div[@class="content-block"]//table')
    for row in h.parse_html_table(table, header_tag="td"):
        data = {k: h.element_text(v) for k, v in row.items()}
        # The source pads the table with a blank row.
        if all(value == "" for value in data.values()):
            continue
        first_name = data.pop("vardas")
        last_name = data.pop("pavarde")
        dob = data.pop("gimimo_data")

        person = context.make("Person")
        person.id = context.make_id(first_name, last_name, dob)
        h.apply_name(person, first_name=first_name, last_name=last_name)
        h.apply_date(person, "birthDate", dob)
        person.add("topics", "sanction")

        sanction = h.make_sanction(context, person, program_key="LT-UNSC1373")
        h.apply_date(sanction, "listingDate", data.pop("data"))
        sanction.add("authorityId", data.pop("isakymo_nr"))
        context.emit(person)
        context.emit(sanction)
        context.audit_data(data)

    main = h.xpath_element(doc, ".//main")
    h.assert_dom_hash(main, "6c9ac704bca11a72e9b83f5a3d3ff26f4f219a87")


def crawl(context: Context) -> None:
    assert context.dataset.model.url
    # Detect if new sanctions programs are added
    index_doc = fetch_html(
        context,
        context.dataset.model.url,
        ".//*[contains(text(), 'Tarptautinės finansinės sankcijos. Įgyvendinimas')]",
        cache_days=1,
    )
    index_main = h.xpath_element(index_doc, ".//main")
    h.assert_dom_hash(index_main, "855204d70de4d40e9d184b2efc528284fdeed189")
    # LIST OF LEGAL ENTITIES OR OTHER ORGANIZATIONS WITHOUT LEGAL PERSONAL STATUS THAT ARE OWNED
    # OR CONTROLLED BY A SANCTIONED ENTITY
    crawl_controllers_list(context)
    # List of natural or legal persons, groups and entities included in the list of natural or legal persons,
    # groups and entities associated with terrorist acts, whose funds and other financial assets must be frozen,
    # established on the basis of UNSCR 1373 (2001) (as amended)
    crawl_unsc_1373_list(context)

    assert_all_accepted(context, raise_on_unaccepted=False)
