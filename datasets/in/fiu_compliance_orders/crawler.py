import re

from lxml.etree import _Element
from pydantic import BaseModel, Field

from zavod import Context, helpers as h
from zavod.extract.llm import DEFAULT_MODEL, run_typed_text_prompt
from zavod.stateful.review import (
    TextSourceValue,
    assert_all_accepted,
    review_extraction,
)


class Order(BaseModel):
    name: str = Field(
        description=(
            "The reporting entity the order is against, as written, without notes "
            "such as '(reporting entity)', 'reg.', '(under liquidation)', 'M/s' or a "
            "town after the name."
        )
    )
    alias: list[str] = Field(
        default_factory=list,
        description="Other names given for the entity, such as a brand in brackets.",
    )
    town: str | None = Field(
        default=None,
        description=(
            "The place given after the name, as written, e.g. 'Raipur' or 'Kolhapur, "
            "Maharashtra'. Leave empty if the place is only part of the name."
        ),
    )
    order_number: str = Field(
        description="The order number as written, e.g. '13/DIR/FIU-IND/2022'."
    )


FIELD_INSTRUCTIONS = "\n".join(
    f"  - {name}: {field.description}" for name, field in Order.model_fields.items()
)
PROMPT = f"""
Extract the reporting entity and the order number from this description of an order
issued by the Financial Intelligence Unit of India (FIU-IND) under Section 13 of the
Prevention of Money Laundering Act. Only use what the description says.

Instructions for specific fields:

{FIELD_INSTRUCTIONS}
"""


def crawl_row(context: Context, row: dict[str, _Element]) -> None:
    pdf_url: str | None = h.xpath_string(row.pop("document"), ".//a/@href")
    str_row = h.cells_to_str(row)
    description = str_row.pop("description")
    date = str_row.pop("date")
    if description is None:
        context.log.warning("Order without description", row=str_row)
        return
    if date is not None:
        date = re.sub(r"(?<=\d)(st|nd|rd|th)\b", "", date)
    else:
        # A few orders have no date in the index or in their PDF.
        context.log.info("Order without date", description=description)

    pdf_url_fix = context.lookup("wrong_pdf_links", description)
    if pdf_url_fix is not None:
        pdf_url = pdf_url_fix.value

    source_value = TextSourceValue(
        key_parts=description,
        label="Order description",
        text=description,
        url=pdf_url,
    )
    extraction = run_typed_text_prompt(
        context, prompt=PROMPT, string=description, response_type=Order
    )
    review = review_extraction(
        context,
        source_value=source_value,
        original_extraction=extraction,
        origin=DEFAULT_MODEL,
        crawler_version=2,
    )
    if not review.accepted:
        # The crawl warns about outstanding reviews once every order is read.
        return
    order = review.extracted_data

    entity = context.make("Company")
    # The description is the only raw value naming the entity; repeats are left to dedupe.
    entity.id = context.make_id(description)
    entity.add("name", order.name, origin=review.origin)
    entity.add("alias", order.alias, origin=review.origin)
    entity.add("address", order.town, origin=review.origin)
    entity.add("topics", "reg.action")

    sanction = h.make_sanction(context, entity)
    sanction.add("authorityId", order.order_number, origin=review.origin)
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
    tables = h.xpath_elements(doc, ".//div[@id='orders']//table")
    assert len(tables) > 0, "No order tables found"
    for table in tables:
        # The 2025 table holds an empty <tr></tr>.
        for empty_row in h.xpath_elements(table, ".//tr[not(*)]"):
            parent = empty_row.getparent()
            assert parent is not None
            parent.remove(empty_row)
        for row in h.parse_html_table(table):
            crawl_row(context, row)

    assert_all_accepted(context, crawler_version=2, raise_on_unaccepted=False)
