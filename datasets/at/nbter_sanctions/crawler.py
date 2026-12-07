import csv
import shutil
from pathlib import Path

from rigour.mime.types import CSV

from zavod import Context
from zavod import helpers as h


def crawl_row(context: Context, row: dict[str, str]) -> None:
    full_name = row.pop("name")
    # Split `other_name` on `/` and trim any extra whitespace
    other_names = row.pop("other name").split("/")
    alias = row.pop("alias")
    notes = row.pop("notes")
    reason = row.pop("reason")
    birth_date = row.pop("date of birth")
    country = row.pop("country")
    birth_place = row.pop("place of birth")
    id_number = row.pop("ID card no.")
    source = row.pop("source")
    entity_type = row.pop("type")
    topics = row.pop("topics")

    entity = None
    if entity_type == "Person":
        entity = context.make("Person")
        entity.id = context.make_id(full_name, birth_place, birth_date)
        entity.add("name", full_name)
        for name in other_names:  # Add other_name parts to alias
            entity.add("alias", name.strip())
        h.apply_date(entity, "birthDate", birth_date)
        entity.add("birthPlace", birth_place, lang="spa")
        entity.add("country", country, lang="deu")
        entity.add("idNumber", id_number)
        entity.add("sourceUrl", source)
    elif entity_type == "Organization":
        entity = context.make("Organization")
        entity.id = context.make_id(full_name, source)
        entity.add("name", full_name)
        for name in other_names:  # Add other_name parts to alias
            entity.add("alias", name.strip())
        entity.add("alias", alias)
        entity.add("notes", notes, lang="deu")
        entity.add("sourceUrl", source)
    else:
        context.log.warning("Unhandled entity type", type=entity_type)

    # Proceed only if the entity was created
    if entity:
        if topics == "sanction":
            entity.add("topics", "sanction")
            sanction = h.make_sanction(context, entity)
            sanction.add("reason", reason, lang="deu")
            context.emit(entity)
            context.emit(sanction)
        elif topics is None:
            context.emit(entity)
        else:
            context.emit(entity)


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
