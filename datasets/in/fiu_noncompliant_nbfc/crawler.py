import re
from pathlib import Path
from typing import NamedTuple

import pdfplumber
from normality import squash_spaces

from zavod import Context, helpers as h
from zavod.stateful.review import assert_all_accepted


class Row(NamedTuple):
    serial: str
    name: str
    office: str
    cin: str
    layer: str
    address: str
    email: str


HEADER = Row(
    "Sr No.",
    "NBFC Name",
    "Regional Office",
    "Corporate Identification Number",
    "Layer",
    "Address",
    "Email ID",
)
# Bracketed parts of a name that are a legal form or "(India)" rather than a note,
# as in "Gladiator Vyapaar (P) Ltd" or "Telecom Finance (India) Limited".
REGULAR_BRACKETS = {"p", "p.", "pvt", "pvt.", "private", "india", "i"}


def crawl_row(
    context: Context, cells: list[str | None], pdf_url: str, as_of: str
) -> None:
    if len(cells) != 7:
        context.log.warning("Unexpected table width", row=cells)
        return
    row = Row(*(squash_spaces(c or "") for c in cells))
    if row == HEADER:
        return
    # Intro paragraphs, sub-table titles and blank rows share the table grid with
    # the data rows, but have no CIN.
    if not row.serial.isdigit():
        if row.cin != "":
            context.log.warning("Row without serial number", row=row)
        return
    name = row.name.rstrip(" ,")
    brackets = re.findall(r"\(([^()]*)\)?", name)
    is_irregular = name.count("(") != name.count(")") or any(
        b.strip().lower() not in REGULAR_BRACKETS for b in brackets
    )

    entity = context.make("Company")
    entity.id = context.make_slug(row.cin)
    h.apply_reviewed_names(
        context,
        entity,
        original=h.Names(name=name),
        is_irregular=is_irregular,
        llm_cleaning=True,
    )
    entity.add("registrationNumber", row.cin)
    entity.add("address", row.address)
    # The PDF wraps long emails across lines, as in "...@GMAIL.C OM".
    entity.add("email", re.split(r"[,;]", row.email.replace(" ", "")))
    entity.add("country", "in")
    entity.add("topics", "reg.warn")

    sanction = h.make_sanction(context, entity)
    sanction.add("sourceUrl", pdf_url)
    h.apply_date(sanction, "date", as_of)

    context.emit(entity)
    context.emit(sanction)


def crawl(context: Context) -> None:
    doc = context.fetch_html(context.data_url, cache_days=1, absolute_links=True)
    # "Notice List of Non-Compliant NBFCs ... as on 30 September 2026 ..more"
    lists: dict[str, str] = {}
    for link in h.xpath_elements(doc, ".//a[contains(@href, 'NonCompliantNBFC')]"):
        parent = link.getparent()
        assert parent is not None
        text = h.element_text(parent)
        match = re.search(r"as on (\d{1,2} \w+ \d{4})", text)
        if match is None:
            context.log.warning("Non-compliant NBFC list without date", text=text)
            continue
        as_of = h.extract_date(context.dataset, match.group(1))[0]
        lists[as_of] = h.xpath_string(link, "./@href")
    if len(lists) == 0:
        context.log.warning("No non-compliant NBFC list linked from the homepage")
        return
    as_of = max(lists)
    pdf_url = lists[as_of]
    path: Path = context.fetch_resource(pdf_url.rsplit("/", 1)[-1], pdf_url)

    with pdfplumber.open(path) as pdf:
        rows = [
            row
            for page in pdf.pages
            for table in page.extract_tables()
            for row in table
        ]
    for cells in rows:
        crawl_row(context, cells, pdf_url, as_of)

    assert_all_accepted(context, raise_on_unaccepted=False)
