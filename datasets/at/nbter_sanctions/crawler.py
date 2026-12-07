import csv
import shutil
from pathlib import Path

from rigour.mime.types import CSV

from zavod import Context
from zavod import helpers as h
from zavod.stateful.review import assert_all_accepted


def crawl_row(
    context: Context, row: dict[str, str], abbreviations: dict[tuple[str, str], str]
) -> None:
    entity_type = row.pop("type")
    # IDs stay keyed on the Google Sheet's values, kept in the _original columns.
    name_original = row.pop("name_original")
    name = row.pop("name_clean")
    source_original = row.pop("source_original")
    source = row.pop("source_clean")
    birth_date = row.pop("date_of_birth")
    birth_place = row.pop("place_of_birth")
    if entity_type == "Person":
        entity = context.make("Person")
        entity.id = context.make_id(name_original, birth_place, birth_date)
        last_name, first_name = name.split(", ")
        entity.add("firstName", first_name, lang="spa")
        entity.add("lastName", last_name, lang="spa")
        h.apply_date(entity, "birthDate", birth_date)
        entity.add("birthPlace", birth_place, lang="spa")
        entity.add("birthCountry", row.pop("country"), lang="deu")
        entity.add(
            "birthCountry",
            context.lookup_value("birth_country", birth_place, warn_unmatched=True),
        )
        entity.add("idNumber", row.pop("id_card_number"))
    elif entity_type == "Organization":
        entity = context.make("Organization")
        entity.id = context.make_id(name_original, source_original)
    else:
        context.log.warning("Unhandled entity type", type=entity_type)
        return

    abbreviation = h.multi_split(row.pop("alias"), ";")
    original = h.Names(
        name=name_original,
        alias=h.multi_split(row.pop("other_name_original"), ";"),
        abbreviation=abbreviation,
    )
    suggested = h.Names(
        name=name,
        alias=h.multi_split(row.pop("other_name_clean"), ";"),
        abbreviation=abbreviation,
    )
    h.apply_reviewed_names(
        context,
        entity,
        original=original,
        suggested=suggested if suggested != original else None,
        lang="spa" if entity_type == "Person" else None,
    )
    entity.add("notes", row.pop("notes"), lang="deu")
    entity.add("sourceUrl", source, original_value=source_original)

    reason = row.pop("reason")
    component_of = context.lookup_value("component_of", reason)
    if component_of is not None:
        organization_id = abbreviations[(component_of, source)]
        membership = context.make("Membership")
        membership.id = context.make_id("membership", entity.id, organization_id)
        membership.add("member", entity)
        membership.add("organization", organization_id)
        membership.add("sourceUrl", source)
        context.emit(membership)

    end_date = row.pop("end_date")
    sanction = h.make_sanction(context, entity, key=end_date, end_date=end_date)
    sanction.set("sourceUrl", source)
    sanction.add(
        "authorityId", context.lookup_value("notice_id", source, warn_unmatched=True)
    )
    sanction.add("reason", reason, lang="deu")
    h.finalize_sanction(context, sanction)
    topics = row.pop("topics")
    if h.is_active(sanction):
        entity.add("topics", topics)
    context.emit(entity)
    context.emit(sanction)
    context.audit_data(row)


def check_notices(context: Context) -> None:
    assert context.dataset.url is not None
    reviewed_urls: dict[str, str] = context.dataset.config["discovery"]["reviewed_urls"]
    doc = context.fetch_html(context.dataset.url, cache_days=1, absolute_links=True)
    urls = h.xpath_strings(doc, ".//a[contains(., 'Kundmachung DL')]/@href")
    if set(urls) != reviewed_urls.keys():
        context.log.warning(
            "OeNB notice links changed: review the notices and sanctions.csv",
            urls=urls,
        )
    for url, digest in reviewed_urls.items():
        h.assert_url_hash(context, url, digest)


def crawl(context: Context) -> None:
    path = context.get_resource_path("source.csv")
    shutil.copyfile(Path(__file__).with_name("sanctions.csv"), path)
    context.export_resource(path, CSV, context.SOURCE_TITLE)
    with open(path, encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    # Organization IDs by abbreviation within a notice, to link the groups it names
    # as part of another.
    abbreviations: dict[tuple[str, str], str] = {}
    for row in rows:
        if row["type"] != "Organization":
            continue
        org_id = context.make_id(row["name_original"], row["source_original"])
        assert org_id is not None
        for abbreviation in h.multi_split(row["alias"], ";"):
            abbreviations[(abbreviation, row["source_clean"])] = org_id
    for row in rows:
        crawl_row(context, row, abbreviations)

    check_notices(context)
    assert_all_accepted(context, raise_on_unaccepted=False)
