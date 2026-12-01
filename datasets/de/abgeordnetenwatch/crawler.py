from typing import Any

from rigour.ids.wikidata import is_qid
from zavod.stateful.positions import categorise

from zavod import Context, Entity
from zavod import helpers as h
from zavod.extract import zyte_api

CACHE_MEDIUM = 7
CACHE_LONG = 30


def make_position(
    context: Context, parliamentary_period: dict[str, Any]
) -> Entity | None:
    parliament_detail = zyte_api.fetch_json(
        context,
        parliamentary_period["parliament"]["api_url"],
        cache_days=CACHE_LONG,
    ).pop("data")
    parliament_label = parliamentary_period["parliament"]["label"]
    parliament_label_long = parliament_detail["label_external_long"]

    # Don't get Members of EU-Parlament
    if "EU" in parliament_label:
        return None

    # Create position
    subnational_area = parliament_label if parliament_label != "Bundestag" else None
    return h.make_position(
        context,
        name=f"Member of the {parliament_label_long}",
        country="Germany",
        subnational_area=subnational_area,
    )


def crawl_mandate(context: Context, mandate: dict[str, Any]) -> None:
    politician = mandate.pop("politician")
    period = mandate.pop("parliament_period")
    period_detail = zyte_api.fetch_json(
        context,
        period["api_url"],
        cache_days=CACHE_MEDIUM,
    ).pop("data")
    position = make_position(context, period_detail)
    if not position:
        return

    politician_url = politician.pop("api_url")
    context.log.info(f"Getting politician {politician_url}")
    politician_detail = zyte_api.fetch_json(
        context,
        politician_url,
        cache_days=CACHE_LONG,
    ).pop("data")

    # Person
    person = context.make("Person")
    wikidata_id = politician_detail.pop("qid_wikidata")
    if wikidata_id is not None and is_qid(wikidata_id):
        person.id = wikidata_id
    else:
        person.id = context.make_id(politician.pop("id"))

    person.add("citizenship", "de")
    person.add("wikidataId", wikidata_id)
    person.add("birthDate", politician_detail.pop("year_of_birth"))
    h.apply_name(
        person,
        full=politician_detail.pop("label"),
        first_name=politician_detail.pop("first_name"),
        last_name=politician_detail.pop("last_name"),
        maiden_name=politician_detail.pop("birth_name"),
    )
    person.add("political", politician_detail["party"]["label"])
    person.add("sourceUrl", politician_detail.pop("abgeordnetenwatch_url"))
    person.add("education", politician_detail.pop("education"))

    # Occupancy
    categorisation = categorise(context, position)
    if not categorisation.is_pep:
        return
    occupancy = h.make_occupancy(
        context,
        person,
        position,
        True,
        period_start=period_detail["start_date_period"],
        start_date=mandate.pop("start_date"),
        period_end=period_detail["end_date_period"],
        end_date=mandate.pop("end_date"),
        categorisation=categorisation,
    )
    if occupancy:
        context.emit(person)
        context.emit(position)
        context.emit(occupancy)

    # Audit mandate
    context.audit_data(
        mandate,
        ignore=[
            "id",
            "entity_type",
            "api_url",
            "label",
            "id_external_administration",
            "id_external_administration_description",
            "type",
            "info",
            "electoral_data",
            "fraction_membership",
        ],
    )

    # Audit
    context.audit_data(
        politician_detail,
        ignore=[
            "id",
            "entity_type",
            "label",
            "api_url",
            "sex",
            "party",
            "party_past",
            "residence",
            "occupation",
            "statistic_questions",
            "statistic_questions_answered",
            "ext_id_bundestagsverwaltung",
            "field_title",
        ],
    )


def crawl(context: Context) -> None:
    # Fetch the source data URL specified in the metadata to a local path:
    total_mandates = None
    range_start = 0
    page_size = 100  # consider updating flush rate when changing this

    while total_mandates is None or range_start < total_mandates:
        context.log.info(f"Get {page_size} mandates from {range_start}")
        # range_end really seems to mean "page size"
        url = f"{context.data_url}&range_start={range_start}&range_end={page_size}"
        api_response = zyte_api.fetch_json(context, url)
        total_mandates = api_response["meta"]["result"]["total"]
        for mandate in api_response.get("data"):
            crawl_mandate(context, mandate)
        range_start += page_size
        context.flush()
