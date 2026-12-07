import csv
import shutil
from pathlib import Path

from rigour.mime.types import CSV

from zavod import Context, helpers as h
from zavod.stateful.review import assert_all_accepted

LOCAL_PATH = Path(__file__).parent


def crawl_row(
    context: Context, row: dict[str, str], organizations: dict[str, str]
) -> None:
    schema = row.pop("type")
    entity = context.make(schema)
    entity.id = row.pop("entity_id")
    name = row.pop("name")
    original = h.Names(
        name=name,
        alias=h.multi_split(row.pop("aliases_original"), ";"),
        abbreviation=h.multi_split(row.pop("abbreviations_original"), ";"),
    )
    suggested = h.Names(
        name=name,
        alias=h.multi_split(row.pop("aliases_clean"), ";"),
        abbreviation=h.multi_split(row.pop("abbreviations_clean"), ";"),
    )
    h.apply_reviewed_names(
        context,
        entity,
        original=original,
        suggested=suggested if suggested != original else None,
        lang="spa" if schema == "Person" else None,
    )
    entity.add("topics", row.pop("topics"))
    source = row.pop("source_url")
    entity.add("sourceUrl", source)
    entity.add("sourceUrl", h.multi_split(row.pop("additional_source_urls"), ";"))
    if schema == "Person":
        last, first = name.split(", ")
        entity.add("firstName", first, lang="spa")
        entity.add("lastName", last, lang="spa")
        h.apply_date(entity, "birthDate", row.pop("birth_date"))
        birth_place = row.pop("birth_place")
        entity.add("birthPlace", birth_place, lang="spa")
        entity.add(
            "birthCountry",
            context.lookup_value("birth_country", birth_place, warn_unmatched=True),
        )
        entity.add("idNumber", row.pop("identity_card_number"))

    component_of = row.pop("component_of")
    if component_of:
        organization_id = organizations[component_of]
        membership = context.make("Membership")
        membership.id = context.make_id("membership", entity.id, organization_id)
        membership.add("member", entity)
        membership.add("organization", organization_id)
        membership.add("sourceUrl", source)
        context.emit(membership)

    sanction = h.make_sanction(context, entity)
    sanction.set("sourceUrl", source)
    sanction.add("authorityId", f"DL 2/2002 idF {row.pop('notice_id')}")
    sanction.add("status", "active", lang="eng")
    sanction.add(
        "provisions", "Einfrieren sämtlicher Vermögenswerte (§ 19 Abs. 1 SanktG 2024)"
    )
    # Publication date of the replacement list. First-listing dates vary by target.
    sanction.add("modifiedAt", "2009-03-18")
    sanction.add("reason", row.pop("reason"))
    h.finalize_sanction(context, sanction)
    context.emit(sanction)
    context.emit(entity)
    context.audit_data(row)


def check_notices(context: Context) -> None:
    assert context.dataset.url is not None
    reviewed_urls: dict[str, str] = context.dataset.config["discovery"]["reviewed_urls"]
    doc = context.fetch_html(context.dataset.url, absolute_links=True)
    urls = h.xpath_strings(doc, "//a[contains(., 'Kundmachung DL ')]/@href")
    if set(urls) != reviewed_urls.keys():
        context.log.warning(
            "OeNB notice links changed: review the notices and sanctions.csv",
            urls=urls,
        )
    for url, digest in reviewed_urls.items():
        h.assert_url_hash(context, url, digest)


def crawl(context: Context) -> None:
    resource_path = context.get_resource_path("source.csv")
    shutil.copyfile(LOCAL_PATH / "sanctions.csv", resource_path)
    context.export_resource(resource_path, CSV, context.SOURCE_TITLE)

    with open(resource_path, encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    organizations = {
        row["name"]: row["entity_id"] for row in rows if row["type"] == "Organization"
    }
    for row in rows:
        crawl_row(context, row, organizations)

    check_notices(context)
    assert_all_accepted(context, raise_on_unaccepted=False)
