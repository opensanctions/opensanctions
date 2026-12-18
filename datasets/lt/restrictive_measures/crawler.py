import csv
from pathlib import Path
from urllib.parse import urljoin

from lxml import html
from rigour.mime.types import HTML

from zavod import Context, Entity
from zavod import helpers as h
from zavod.extract import zyte_api
from zavod.extract.names.clean import LangText
from zavod.stateful.review import assert_all_accepted

# rigour.mime.types.DOCX is truncated ("...wordprocessing"), so it never matches.
DOCX_MIME_TYPE = (
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
)


def fetch_docx(context: Context, filename: str, url: str) -> Path:
    # fetch_resource reuses a file of the same name, so always download afresh.
    context.get_resource_path(filename).unlink(missing_ok=True)
    _, _, _, path = zyte_api.fetch_resource(
        context,
        filename,
        urljoin(context.data_url, url),
        expected_media_type=DOCX_MIME_TYPE,
    )
    return path


def monitor(context: Context) -> None:
    _, _, _, page_html = zyte_api.fetch_text(
        context, context.data_url, expected_media_type=HTML
    )
    page = html.fromstring(page_html)
    resolution_url = h.xpath_string(
        page, "//a[contains(@href, '/rs/legalact/')][contains(@href, 'DOCX')]/@href"
    )
    annex_url = h.xpath_string(
        page,
        "//a[contains(@href, '/rs/lasupplement/')][not(contains(@href, 'format'))]/@href",
    )
    resolution = fetch_docx(context, "resolution.docx", resolution_url)
    annex = fetch_docx(context, "source.docx", annex_url)
    context.export_resource(annex, DOCX_MIME_TYPE, title=context.SOURCE_TITLE)

    unchanged = [
        # Status, validity dates, chronology, consolidated versions and amendment
        # drafts. The side panel (amendments, suspension) loads by AJAX, so a court
        # suspension is not detected.
        h.assert_dom_hash(
            h.xpath_element(page, "//table[contains(@class, 'legalActHeaderTable')]"),
            "4a553b7bbcbfeb5a95f46b0ee86fffeb2001431a",
            text_only=True,
        ),
        h.assert_file_hash(resolution, "b42538d60b2cb009342ef48249d869e56e37b203"),
        h.assert_file_hash(annex, "b16e2652ad984430d37f0f4befcd707e99c75723"),
    ]
    if not all(unchanged):
        context.log.warning(
            "Resolution 770 or its annex changed: update freezes.csv, "
            "see the runbook in the YAML"
        )


def crawl_passport(context: Context, entity: Entity, passport: str) -> None:
    res = context.lookup("passport", passport, warn_unmatched=True)
    if res is None:
        return
    entity.add("citizenship", res.citizenship)
    doc = h.make_identification(
        context,
        entity,
        number=res.number,
        country=res.country,
        start_date=res.start_date,
        end_date=res.end_date,
        summary=passport,
        passport=True,
    )
    if doc is not None:
        context.emit(doc)


def crawl_row(context: Context, row: dict[str, str]) -> None:
    name = row.pop("name")
    birth_date = row.pop("birth_date")
    entity = context.make(row.pop("type"))
    entity.id = context.make_id(name, birth_date)
    aliases = [
        LangText(text=row.pop(column), lang=lang)
        for column, lang in (("name_russian", "rus"), ("name_uzbek", "uzb"))
    ]
    h.apply_reviewed_names(
        context,
        entity,
        original=h.Names(name=name, alias=[a for a in aliases if a.text != ""]),
    )
    h.apply_date(entity, "birthDate", birth_date)
    entity.add("birthPlace", row.pop("birth_place"))
    entity.add("gender", row.pop("gender"))
    entity.add("position", row.pop("position"))
    passport = row.pop("passport")
    if passport != "":
        crawl_passport(context, entity, passport)

    sanction = h.make_sanction(context, entity, program_key="LT-RUS")
    sanction.set("sourceUrl", row.pop("source_url"))
    sanction.add("reason", row.pop("reasons_for_listing"))
    sanction.add("provisions", "Asset freeze")
    h.apply_date(sanction, "listingDate", row.pop("listing_date"))
    h.apply_date(sanction, "startDate", row.pop("entry_into_force"))
    h.apply_date(sanction, "endDate", row.pop("end_date"))
    h.finalize_sanction(context, sanction)

    if h.is_active(sanction):
        entity.add("topics", "sanction")
    context.emit(sanction)
    context.emit(entity)
    context.audit_data(row)


def crawl(context: Context) -> None:
    # A failed check must not stop the list being published: status and topics
    # still follow the dates in freezes.csv.
    try:
        monitor(context)
    except Exception as exc:
        context.log.warning(
            "Could not check the source on e-tar.lt, see the runbook in the YAML",
            error=repr(exc),
        )

    with open(Path(__file__).parent / "freezes.csv", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            crawl_row(context, row)

    assert_all_accepted(context, raise_on_unaccepted=False)
