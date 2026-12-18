import re
from pathlib import Path

import pdfplumber

from zavod import Context, helpers as h
from zavod.stateful.review import assert_all_accepted

HEADER = [
    "Sr No.",
    "NBFC Name",
    "Regional Office",
    "Corporate Identification Number",
    "Layer",
    "Address",
    "Email ID",
]
# Bracketed parts of a name that are a legal form or "(India)" rather than a note,
# as in "Gladiator Vyapaar (P) Ltd" or "Telecom Finance (India) Limited".
REGULAR_BRACKETS = {"p", "p.", "pvt", "pvt.", "private", "india", "i"}


def parse_emails(context: Context, cell: str) -> list[str]:
    """Rejoin addresses that the PDF wraps across lines, as in "...@GMAIL.C\\nOM"
    or "cro@\\ntnpowerfinance.com", and split cells that hold several."""
    emails: list[str] = []
    prefix = ""
    for token in re.split(r"[\s,;]+", cell):
        if token == "" or token == "-NA-":
            continue
        if "@" in token and not token.startswith("@"):
            emails.append(prefix + token)
            prefix = ""
        elif len(emails) > 0 and prefix == "":
            emails[-1] += token
        else:
            prefix += token
    if prefix != "":
        context.log.warning("Unparsed email fragment", cell=cell, fragment=prefix)
    return emails


def crawl_row(context: Context, row: list[str], pdf_url: str, as_of: str) -> None:
    _, name, _, cin, _, address, email = row
    name = name.rstrip(" ,")
    brackets = re.findall(r"\(([^()]*)\)?", name)
    is_irregular = name.count("(") != name.count(")") or any(
        b.strip().lower() not in REGULAR_BRACKETS for b in brackets
    )

    entity = context.make("Company")
    entity.id = context.make_slug(cin)
    h.apply_reviewed_names(
        context,
        entity,
        original=h.Names(name=name),
        is_irregular=is_irregular,
        llm_cleaning=True,
    )
    entity.add("registrationNumber", cin)
    entity.add("address", address)
    entity.add("email", parse_emails(context, email))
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
        for page in pdf.pages:
            for table in page.extract_tables():
                for cells in table:
                    row = [re.sub(r"\s+", " ", c or "").strip() for c in cells]
                    if row == HEADER:
                        continue
                    if len(row) != 7:
                        context.log.warning("Unexpected table width", row=row)
                        continue
                    # Intro paragraphs, sub-table titles and blank rows share
                    # the table grid with the data rows, but have no CIN.
                    if not row[0].isdigit():
                        if row[3] != "":
                            context.log.warning("Row without serial number", row=row)
                        continue
                    crawl_row(context, row, pdf_url, as_of)

    assert_all_accepted(context, raise_on_unaccepted=False)
