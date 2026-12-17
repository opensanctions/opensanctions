import zipfile
from pathlib import Path
from urllib.parse import urljoin

from lxml import etree, html
from rigour.mime.types import HTML

from zavod import Context
from zavod import helpers as h
from zavod.extract import zyte_api
from zavod.extract.names.clean import LangText
from zavod.stateful.review import assert_all_accepted
from zavod.util import Element

# rigour.mime.types.DOCX is truncated ("...wordprocessing"), so it never matches.
DOCX = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"


def fetch_docx(context: Context, filename: str, url: str) -> Path:
    _, _, _, path = zyte_api.fetch_resource(
        context, filename, urljoin(context.data_url, url), expected_media_type=DOCX
    )
    return path


def parse_docx(path: Path) -> Element:
    with zipfile.ZipFile(path) as docx:
        doc = etree.fromstring(docx.read("word/document.xml"))
    h.remove_namespace(doc)
    # Article numbers such as 3¹ are a digit plus a superscript run; without this
    # they would read as 31.
    for t in h.xpath_elements(doc, ".//r[rPr/vertAlign/@val='superscript']/t"):
        t.text = (t.text or "").translate(str.maketrans("0123456789", "⁰¹²³⁴⁵⁶⁷⁸⁹"))
    return doc


def paragraphs(el: Element) -> list[str]:
    texts = [h.element_text(p) for p in h.xpath_elements(el, ".//p")]
    return [text for text in texts if text != ""]


def crawl_row(
    context: Context, row: dict[str | None, Element], end_date: str | None
) -> None:
    raw_name, *details = paragraphs(row["identity"])
    aliases: list[str | LangText] = []
    props: dict[str, list[str]] = {}
    for detail in details:
        # "Gimimo data: <date>" or "(rusų k.: <name>)"
        label, _, value = detail.partition(":")
        res = context.lookup("identifying_label", label, warn_unmatched=True)
        if res is None or res.value is None:
            continue
        value = value.strip()
        if res.value == "alias":
            aliases.append(LangText(text=value.removesuffix(")"), lang=res.lang))
        else:
            props.setdefault(res.value, []).append(value)

    birth_dates = props.pop("birthDate", [])
    # The list covers natural and legal persons; only a birth date tells them apart.
    entity = context.make("Person" if birth_dates else "LegalEntity")
    entity.id = context.make_id(raw_name, *birth_dates)
    h.apply_reviewed_names(
        context, entity, original=h.Names(name=raw_name, alias=aliases)
    )
    h.apply_dates(entity, "birthDate", birth_dates)
    for passport in props.pop("passport", []):
        res = context.lookup("passport", passport, warn_unmatched=True)
        if res is not None:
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
    for prop, values in props.items():
        entity.add(prop, values)

    sanction = h.make_sanction(context, entity, program_key="LT-RUS")
    sanction.add("reason", "\n".join(paragraphs(row["reason"])))
    sanction.add("provisions", "Asset freeze")
    h.apply_date(sanction, "listingDate", h.element_text(row["listing_date"]))
    h.apply_date(sanction, "endDate", end_date)
    h.finalize_sanction(context, sanction)

    if h.is_active(sanction):
        entity.add("topics", "sanction")
    context.emit(sanction)
    context.emit(entity)


def crawl(context: Context) -> None:
    _, _, _, page_html = zyte_api.fetch_text(
        context, context.data_url, expected_media_type=HTML
    )
    page = html.fromstring(page_html)
    consolidated = h.element_text(
        h.xpath_element(
            page,
            "//td[normalize-space(.)='Galiojanti suvestinė redakcija:']"
            "/following-sibling::td[1]",
        )
    )
    if consolidated != "Nėra":
        context.log.warning(
            "Resolution 770 has a consolidated version, see the runbook in the YAML",
            consolidated=consolidated,
        )
    (resolution_url,) = h.xpath_strings(
        page, "//a[contains(@href, '/rs/legalact/')][contains(@href, 'DOCX')]/@href"
    )
    (annex_url,) = h.xpath_strings(
        page,
        "//a[contains(@href, '/rs/lasupplement/')][not(contains(@href, 'format'))]/@href",
    )

    resolution = parse_docx(fetch_docx(context, "resolution.docx", resolution_url))
    (expiry,) = [p for p in paragraphs(resolution) if "netenka galios" in p]
    end_date = context.lookup_value("expiry", expiry, warn_unmatched=True)

    path = fetch_docx(context, "source.docx", annex_url)
    context.export_resource(path, DOCX, title=context.SOURCE_TITLE)
    table = h.xpath_element(parse_docx(path), ".//tbl")
    header, *rows = h.xpath_elements(table, "./tr")
    columns = [
        context.lookup_value("columns", h.element_text(tc), warn_unmatched=True)
        for tc in h.xpath_elements(header, "./tc")
    ]
    for row in rows:
        cells = h.xpath_elements(row, "./tc")
        crawl_row(context, dict(zip(columns, cells, strict=True)), end_date)

    assert_all_accepted(context, raise_on_unaccepted=False)
