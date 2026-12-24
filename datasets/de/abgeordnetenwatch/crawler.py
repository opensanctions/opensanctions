import re
from itertools import batched
from typing import Any
from urllib.parse import urljoin

from rigour.ids.wikidata import is_qid

from zavod import Context, Entity
from zavod import helpers as h
from zavod.stateful.positions import categorise


def fetch_records(
    context: Context, endpoint: str, params: dict[str, Any]
) -> dict[int, dict[str, Any]]:
    """Fetch all records of an endpoint matching a query, keyed by their ID."""
    url = urljoin(context.data_url, endpoint)
    response = context.fetch_json(url, params=params)
    records = {record["id"]: record for record in response["data"]}
    total = response["meta"]["result"]["total"]
    assert len(records) == total, (url, len(records), total)
    return records


def make_position(
    context: Context,
    period_record: dict[str, Any],
    parliaments: dict[int, dict[str, Any]],
) -> Entity | None:
    parliament_label = period_record["parliament"]["label"]
    parliament_label_long = parliaments[period_record["parliament"]["id"]][
        "label_external_long"
    ]

    # Don't get Members of EU-Parlament
    if "EU" in parliament_label:
        return None

    is_national = parliament_label == "Bundestag"
    return h.make_position(
        context,
        name=f"Member of the {parliament_label_long}",
        country="Germany",
        topics=["gov.legislative", "gov.national" if is_national else "gov.state"],
        subnational_area=None if is_national else parliament_label,
        lang="eng",
    )


def crawl_mandate(
    context: Context,
    mandate: dict[str, Any],
    politician_record: dict[str, Any],
    period_record: dict[str, Any],
    parliaments: dict[int, dict[str, Any]],
) -> None:
    position = make_position(context, period_record, parliaments)
    if not position:
        return

    # Person
    person = context.make("Person")
    wikidata_id = politician_record.pop("qid_wikidata")
    if wikidata_id is not None and is_qid(wikidata_id):
        person.id = wikidata_id
    else:
        person.id = context.make_id(politician_record.pop("id"))

    # Bundestag members must be German: Federal Elections Act (BWahlG), § 15(1) no. 1,
    # https://www.gesetze-im-internet.de/bwahlg/__15.html
    # State authority in the states can also be held only by Germans: Basic Law,
    # Art. 20(2) and 28(1), as interpreted in BVerfGE 83, 37 (headnote 4),
    # https://www.servat.unibe.ch/dfr/bv083037.html
    person.add("citizenship", "de")
    person.add("wikidataId", wikidata_id)
    person.add("birthDate", politician_record.pop("year_of_birth"))
    h.apply_name(
        person,
        full=politician_record.pop("label"),
        first_name=politician_record.pop("first_name"),
        last_name=politician_record.pop("last_name"),
        maiden_name=politician_record.pop("birth_name"),
    )
    party = politician_record.pop("party")
    if party is not None:
        person.add("political", party["label"])
    person.add("gender", politician_record.pop("sex"))
    # The API gives profile links on its own host, where they return HTTP 404.
    profile_url = politician_record.pop("abgeordnetenwatch_url")
    person.add(
        "sourceUrl",
        profile_url.replace(
            "https://api.abgeordnetenwatch.de/", "https://www.abgeordnetenwatch.de/"
        ),
    )
    person.add("education", politician_record.pop("education"))

    # Occupancy
    categorisation = categorise(context, position)
    if not categorisation.is_pep:
        return
    # In older terms, the source often gives the date when the person first entered the
    # parliament, not when the mandate of this term began.
    start_date = mandate.pop("start_date")
    if start_date is not None and start_date < period_record["start_date_period"]:
        start_date = None
    occupancy = h.make_occupancy(
        context,
        person,
        position,
        period_start=period_record["start_date_period"],
        start_date=start_date,
        period_end=period_record["end_date_period"],
        end_date=mandate.pop("end_date"),
        categorisation=categorisation,
    )
    electoral_data = mandate.pop("electoral_data")
    constituency = electoral_data.pop("constituency")
    # The API leaves this key out for some mandates.
    memberships = mandate.pop("fraction_membership", [])
    if occupancy:
        # "SPD (Bundestag 2025 - 2029)" -> "SPD": strip the final parenthesised period
        if constituency is not None:
            label = re.sub(r" \([^()]+\)$", "", constituency["label"])
            occupancy.add("constituency", label)
        for membership in memberships:
            label = re.sub(r" \([^()]+\)$", "", membership["fraction"]["label"])
            occupancy.add("politicalGroup", label)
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
            "politician",
            "parliament_period",
        ],
    )
    context.audit_data(
        electoral_data,
        ignore=[
            "id",
            "entity_type",
            "label",
            "electoral_list",
            "list_position",
            "constituency_result",
            "constituency_result_count",
            "mandate_won",
        ],
    )

    # Audit
    context.audit_data(
        politician_record,
        ignore=[
            "id",
            "entity_type",
            "label",
            "api_url",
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
    parliaments = fetch_records(context, "parliaments", {"range_end": 1000})
    periods = fetch_records(
        context,
        "parliament-periods",
        {"type": "legislature", "range_end": 1000},
    )

    mandates: list[dict[str, Any]] = []
    total_mandates = None
    while total_mandates is None or len(mandates) < total_mandates:
        context.log.info(f"Get mandates from {len(mandates)}")
        # range_end really seems to mean "page size"
        response = context.fetch_json(
            context.data_url,
            params={"range_start": len(mandates), "range_end": 1000},
        )
        total_mandates = response["meta"]["result"]["total"]
        assert response["data"], (len(mandates), total_mandates)
        mandates.extend(response["data"])

    # The API allows 30 requests per minute, so fetch each politician only once and in
    # bulk. It rejects the URL for 1000 IDs as too long.
    politician_ids = {mandate["politician"]["id"] for mandate in mandates}
    politicians: dict[int, dict[str, Any]] = {}
    for id_batch in batched(sorted(politician_ids), 500):
        id_filter = f"[{','.join(map(str, id_batch))}]"
        politicians.update(
            fetch_records(
                context, "politicians", {"id[in]": id_filter, "range_end": 500}
            )
        )

    for mandate in mandates:
        crawl_mandate(
            context,
            mandate,
            # Copied because crawl_mandate consumes the record, and a politician can
            # hold several mandates.
            dict(politicians[mandate["politician"]["id"]]),
            periods[mandate["parliament_period"]["id"]],
            parliaments,
        )
