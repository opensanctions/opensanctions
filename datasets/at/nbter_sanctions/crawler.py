import csv
import shutil
from pathlib import Path

from rigour.mime.types import CSV

from zavod import Context, helpers as h
from zavod.stateful.review import assert_all_accepted

LOCAL_PATH = Path(__file__).parent


def make_names(
    context: Context, name: str, aliases: str, abbreviations: str, lang: str | None
) -> h.Names:
    names = h.Names()
    names.add("name", name, lang=context.lookup_value("name_lang", name, lang))
    # Unlisted aliases are the notice's German translations.
    for alias in h.multi_split(aliases, ";"):
        names.add("alias", alias, lang=context.lookup_value("name_lang", alias, "deu"))
    for abbreviation in h.multi_split(abbreviations, ";"):
        names.add("abbreviation", abbreviation)
    return names


def crawl_row(
    context: Context, row: dict[str, str], organizations: dict[str, str]
) -> None:
    schema = row.pop("type")
    entity = context.make(schema)
    entity.id = row.pop("entity_id")
    name = row.pop("name")
    lang = "spa" if schema == "Person" else None
    original = make_names(
        context,
        name,
        row.pop("aliases_original"),
        row.pop("abbreviations_original"),
        lang,
    )
    suggested = make_names(
        context, name, row.pop("aliases_clean"), row.pop("abbreviations_clean"), lang
    )
    h.apply_reviewed_names(
        context,
        entity,
        original=original,
        suggested=suggested if suggested != original else None,
    )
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

    reason = row.pop("reason")
    member_of = h.multi_split(row.pop("component_of"), ";")
    if schema == "Person":
        result = context.lookup("member_of", reason, warn_unmatched=True)
        member_of = [] if result is None else result.values
    for group in member_of:
        organization_id = organizations[group]
        membership = context.make("Membership")
        membership.id = context.make_id("membership", entity.id, organization_id)
        membership.add("member", entity)
        membership.add("organization", organization_id)
        membership.add("sourceUrl", source)
        context.emit(membership)

    sanction = h.make_sanction(context, entity, end_date=row.pop("end_date"))
    sanction.set("sourceUrl", source)
    sanction.add("authorityId", row.pop("notice_id"))
    sanction.add(
        "provisions",
        "Einfrieren sämtlicher Vermögenswerte (§ 19 Abs. 1 SanktG 2024)",
        lang="deu",
    )
    # Publication of DL 1/2009, which replaced the whole list. First-listing dates vary.
    sanction.add("modifiedAt", "2009-03-18")
    sanction.add("reason", reason, lang="deu")
    h.finalize_sanction(context, sanction)
    topics = row.pop("topics")
    if h.is_active(sanction):
        entity.add("topics", topics)
        sanction.add("status", "active")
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
