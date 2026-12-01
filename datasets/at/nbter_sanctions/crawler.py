import csv
import re
import shutil
from pathlib import Path
from urllib.parse import urldefrag, urlsplit

from rigour.mime.types import CSV, PDF

from zavod import Context, helpers as h
from zavod.archive import dataset_artifact_path

RIS_URL = (
    "https://www.ris.bka.gv.at/NormDokument.wxe?"
    "Abfrage=Bundesnormen&Gesetzesnummer=20012831&Paragraf=19"
)
PRESERVATION = (
    "Die Verordnung (Kundmachung) der Oesterreichischen Nationalbank DL 2/2002 "
    "in der Fassung der Verordnung (Kundmachung) DL 1/2009 gilt als Verordnung "
    "nach § 2 Abs. 1 dieses Bundesgesetzes und erstreckt sich auf sämtliche "
    "Vermögenswerte der darin genannten Personen und Einrichtungen. "
)
OENB_SCOPE = (
    "Gemäß § 19 Abs 1 Sanktionengesetz 2024 (SanktG) gilt die Verordnung "
    "(Kundmachung) der Oesterreichischen Nationalbank DL 2/2002 in der Fassung "
    "der Verordnung (Kundmachung) DL 1/2009 als Verordnung nach § 2 Abs. 1 "
    "SanktG und erstreckt sich auf sämtliche Vermögenswerte der darin genannten Personen."
)


def check_notices(context: Context, reviewed_urls: dict[str, str]) -> None:
    assert context.dataset.url is not None
    doc = context.fetch_html(context.dataset.url, absolute_links=True)
    scope = h.xpath_element(
        doc,
        "//h6[contains(., 'Maßnahmen zur Bekämpfung des Terrorismus')]/following-sibling::p[1]",
    )
    if h.element_text(scope) != OENB_SCOPE:
        raise ValueError(
            "The OeNB's explanation of the applicable regulation has changed"
        )
    urls = h.xpath_strings(doc, "//a[contains(., 'Kundmachung DL ')]/@href")
    if set(urls) != reviewed_urls.keys() or len(urls) != len(reviewed_urls):
        raise ValueError(f"OeNB notice links have changed: {urls}")
    for url, digest in reviewed_urls.items():
        filename = Path(urlsplit(url).path).name
        path = dataset_artifact_path(context.dataset.name, context.version, filename)
        path.write_bytes(context.fetch_response(url).content)
        h.assert_file_hash(path, digest, raise_exc=True)
        context.export_resource(path, PDF, title=filename)

    doc = context.fetch_html(RIS_URL)
    preservation = h.xpath_element(
        doc,
        "//ol[@class='wai-absatz-list']/li[1]/div/div/span/span[@aria-hidden='true']",
    )
    expiry = h.xpath_element(doc, "//div[h3='Außerkrafttretensdatum']")
    if (
        not h.element_text(preservation).startswith(PRESERVATION)
        or h.element_text(expiry) != "Außerkrafttretensdatum"
    ):
        raise ValueError("The current RIS text of SanktG 2024 § 19(1) has changed")


def crawl_row(
    context: Context, row: dict[str, str], organizations: dict[str, str]
) -> None:
    schema = row.pop("type")
    topic = row.pop("topics")
    notice = row.pop("notice_id")
    if (
        schema not in {"Person", "Organization"}
        or topic != "sanction"
        or notice != "DL 1/2009"
    ):
        raise ValueError(f"Unexpected type, topic or notice: {(schema, topic, notice)}")
    entity = context.make(schema)
    entity.id = row.pop("entity_id")
    if re.fullmatch(r"at-nbter-[0-9a-f]{40}", entity.id) is None:
        raise ValueError(f"Invalid entity ID: {entity.id}")
    name = row.pop("name")
    if not name:
        raise ValueError(f"Missing name: {entity.id}")
    h.apply_reviewed_names(
        context,
        entity,
        original=h.Names(name=name),
        lang="spa" if schema == "Person" else None,
    )
    entity.add("topics", topic)
    entity.add("alias", h.multi_split(row.pop("aliases_clean"), ";"))
    entity.add("abbreviation", h.multi_split(row.pop("abbreviations_clean"), ";"))
    source = row.pop("source_url")
    entity.add("sourceUrl", source)
    entity.add("sourceUrl", h.multi_split(row.pop("additional_source_urls"), ";"))
    birth_date = row.pop("birth_date")
    birth_place = row.pop("birth_place")
    birth_country = row.pop("birth_country")
    card = row.pop("identity_card_number")
    component_of = row.pop("component_of")
    reason = row.pop("reason")
    if schema == "Person":
        last, separator, first = name.partition(", ")
        if (
            not (
                last
                and separator
                and first
                and birth_date
                and birth_place
                and birth_country
                and card
            )
            or component_of
        ):
            raise ValueError(f"Invalid person details: {entity.id}")
        entity.add("firstName", first, lang="spa")
        entity.add("lastName", last, lang="spa")
        h.apply_date(entity, "birthDate", birth_date)
        entity.add("birthPlace", birth_place, lang="spa")
        entity.add("birthCountry", birth_country)
        entity.add("idNumber", card)
    elif birth_date or birth_place or birth_country or card:
        raise ValueError(f"Person details on an organization row: {entity.id}")

    if component_of:
        organization_id = organizations[component_of]
        if organization_id == entity.id:
            raise ValueError(f"Self-referencing organization: {entity.id}")
        membership = context.make("Membership")
        membership.id = context.make_id("membership", entity.id, organization_id)
        membership.add("member", entity)
        membership.add("organization", organization_id)
        membership.add("sourceUrl", source)
        context.emit(membership)
        if not reason:
            reason = f"Teil der in Ziffer 2 lit. b genannten terroristischen Vereinigung {component_of}."

    sanction = h.make_sanction(context, entity)
    sanction.set("sourceUrl", source)
    sanction.add("authorityId", f"DL 2/2002 idF {notice}")
    sanction.add("status", "active", lang="eng")
    sanction.add(
        "provisions", "Einfrieren sämtlicher Vermögenswerte (§ 19 Abs. 1 SanktG 2024)"
    )
    # Publication date of the replacement list. First-listing dates vary by target.
    sanction.add("modifiedAt", "2009-03-18")
    sanction.add("reason", reason)
    h.finalize_sanction(context, sanction)
    context.emit(sanction)
    context.emit(entity)
    # The archived CSV retains the verbatim variants alongside the reviewed values.
    context.audit_data(row, ignore=["aliases_original", "abbreviations_original"])


def crawl(context: Context) -> None:
    reviewed_urls: dict[str, str] = context.dataset.config["discovery"]["reviewed_urls"]
    source_file = Path(__file__).with_name("sanctions.csv")
    resource_path = dataset_artifact_path(
        context.dataset.name, context.version, "source.csv"
    )
    shutil.copyfile(source_file, resource_path)
    context.export_resource(resource_path, CSV, context.SOURCE_TITLE)

    with resource_path.open(encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh, strict=True))
    if not rows or any(None in row or None in row.values() for row in rows):
        raise ValueError("Empty or malformed sanctions.csv")
    if len({row["entity_id"] for row in rows}) != len(rows):
        raise ValueError("Duplicate entity ID in sanctions.csv")
    organizations = {
        row["name"]: row["entity_id"] for row in rows if row["type"] == "Organization"
    }
    for row in rows:
        if urldefrag(row["source_url"]).url not in reviewed_urls:
            raise ValueError(
                f"Unreviewed source URL in sanctions.csv: {row['source_url']}"
            )
    check_notices(context, reviewed_urls)
    for row in rows:
        crawl_row(context, row, organizations)
