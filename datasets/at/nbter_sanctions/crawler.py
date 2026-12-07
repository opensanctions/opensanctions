import csv
import shutil
from pathlib import Path

from rigour.mime.types import CSV

from zavod import Context
from zavod import helpers as h


def crawl_row(context: Context, row: dict[str, str]) -> None:
    entity_type = row.pop("type")
    # IDs stay keyed on the Google Sheet's values, kept in the _original columns.
    name_original = row.pop("name_original")
    other_names_original = row.pop("other_name_original")
    source_original = row.pop("source_original")
    source = row.pop("source_clean")
    birth_date = row.pop("date_of_birth")
    birth_place = row.pop("place_of_birth")
    if entity_type == "Person":
        entity = context.make("Person")
        entity.id = context.make_id(name_original, birth_place, birth_date)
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
    entity.add("name", row.pop("name_clean"), original_value=name_original)
    entity.add(
        "alias",
        h.multi_split(row.pop("other_name_clean"), ";"),
        original_value=other_names_original,
    )
    entity.add("alias", h.multi_split(row.pop("alias"), ";"))
    entity.add("notes", row.pop("notes"), lang="deu")
    entity.add("sourceUrl", source, original_value=source_original)

    end_date = row.pop("end_date")
    sanction = h.make_sanction(context, entity, key=end_date, end_date=end_date)
    sanction.add("reason", row.pop("reason"), lang="deu")
    topics = row.pop("topics")
    if h.is_active(sanction):
        entity.add("topics", topics)
    context.emit(entity)
    context.emit(sanction)
    context.audit_data(row)


def crawl(context: Context) -> None:
    url = context.dataset.model.url
    assert url is not None
    doc = context.fetch_html(url, cache_days=1, absolute_links=True)
    urls = h.xpath_strings(doc, ".//a[contains(., 'Kundmachung DL')]/@href")
    assert len(urls) == 2, "Expected exactly 2 links in the document"
    h.assert_url_hash(context, urls[0], "789ade7d1cbb8e3e710b75dd8e9376a45f08a4f3")
    # Kundmachung DL 2/2002 der OeNB – September 2002 (PDF, 35,9 KB)
    h.assert_url_hash(context, urls[1], "90eb57b3b927a57916b15cf6637737d761c2d139")
    # Kundmachung DL 1/2009 der OeNB – März 2009 (PDF, 72,8 KB)

    path = context.get_resource_path("source.csv")
    shutil.copyfile(Path(__file__).with_name("sanctions.csv"), path)
    context.export_resource(path, CSV, context.SOURCE_TITLE)
    with open(path, encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            crawl_row(context, row)
