import re

from lxml.etree import _Element

from zavod import Context, helpers as h
from zavod.stateful.review import assert_all_accepted

# "<Name>, Order-in-Original No. 13/DIR/FIU-IND/2022" (separator and hyphens vary,
# sometimes with "u/s Section 13" before or after the order number), or
# "Order in original No. 11/DIR/FIU-IND/2026 in the matter of Kraken u/s Section 13".
ORDER_IN_ORIGINAL = r"Order[\s-]+in[\s-]+original\s+No\.?\s*"
SECTION = r"\s+u/s\s+Section\s+13"
DESCRIPTION_RES = [
    re.compile(
        rf"^(?P<name>.+?)(?:{SECTION})?[\s,.-]*{ORDER_IN_ORIGINAL}"
        rf"(?P<order>.+?)(?:{SECTION})?[\s.]*$",
        re.IGNORECASE,
    ),
    re.compile(
        rf"^{ORDER_IN_ORIGINAL}(?P<order>\S+)\s+in\s+the\s+matter\s+of\s+"
        rf"(?P<name>.+?)(?:{SECTION})?$",
        re.IGNORECASE,
    ),
]


def crawl_row(context: Context, row: dict[str, _Element], pdf_urls: set[str]) -> None:
    pdf_url: str | None = h.xpath_string(row.pop("document"), ".//a/@href")
    str_row = h.cells_to_str(row)
    description = str_row.pop("description")
    date = str_row.pop("date")
    if description is None:
        context.log.warning("Order without description", row=str_row)
        return

    match = DESCRIPTION_RES[0].match(description) or DESCRIPTION_RES[1].match(
        description
    )
    if match is None:
        context.log.warning("Cannot parse order description", description=description)
        return
    name = match.group("name").strip(" ,.-")
    order_no = re.sub(r"\s+", "", match.group("order"))

    if date is not None:
        date = re.sub(r"(?<=\d)(st|nd|rd|th)\b", "", date)
        if not h.within_max_age(context, date):
            return
    else:
        # A few orders have no date in the index or in their PDF; the order
        # number's year is the closest the source gets.
        year = order_no.rsplit("/", 1)[-1]
        if not h.within_max_age(context, year):
            return
        context.log.info("Order without date", order_no=order_no, name=name)

    if pdf_url in pdf_urls:
        # The index has linked one order's PDF from another order's row.
        context.log.warning(
            "PDF already linked from another order",
            order_no=order_no,
            pdf_url=pdf_url,
        )
        pdf_url = None
    elif pdf_url is not None:
        pdf_urls.add(pdf_url)

    entity = context.make("Company")
    entity.id = context.make_id(name)
    h.apply_reviewed_name_string(context, entity, string=name, llm_cleaning=True)
    entity.add("topics", "reg.action")

    sanction = h.make_sanction(context, entity, key=order_no)
    sanction.add("authorityId", order_no)
    sanction.add("sourceUrl", pdf_url)
    h.apply_date(sanction, "listingDate", date)

    if pdf_url is not None:
        article = h.make_article(context, pdf_url, title=description, published_at=date)
        documentation = h.make_documentation(context, entity, article)
        context.emit(article)
        context.emit(documentation)

    context.emit(entity)
    context.emit(sanction)
    context.audit_data(str_row, ignore=["s_no", "document_size"])


def crawl(context: Context) -> None:
    doc = context.fetch_html(context.data_url, cache_days=1, absolute_links=True)
    pdf_urls: set[str] = set()
    for table in h.xpath_elements(doc, ".//div[@id='orders']//table"):
        # The 2025 table holds an empty <tr></tr>.
        for empty_row in h.xpath_elements(table, ".//tr[not(*)]"):
            parent = empty_row.getparent()
            assert parent is not None
            parent.remove(empty_row)
        for row in h.parse_html_table(table):
            crawl_row(context, row, pdf_urls)

    assert_all_accepted(context, raise_on_unaccepted=False)
