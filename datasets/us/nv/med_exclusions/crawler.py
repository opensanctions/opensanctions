from typing import Any
from normality import slugify, squash_spaces
from rigour.mime.types import PDF
from rigour.names import extract_org_types
from pdfplumber.page import Page

from zavod import Context, Entity, helpers as h
from zavod.extract import zyte_api
from zavod.stateful.review import assert_all_accepted

# rigour reads each of these as a legal form, but on a medical provider they are a
# generational suffix or a credential: "Claude Arthur Verbal II", "Gary Ridenour OD".
PERSON_SUFFIXES = {"ii", "iii", "iv", "od", "pt"}


def is_business(name: str) -> bool:
    """Whether a name carries a legal form, which a person's name doesn't."""
    return any(norm not in PERSON_SUFFIXES for _, norm in extract_org_types(name))


def controlling_interest_holders(context: Context, value: str | None) -> list[str]:
    """Split a controlling-interest cell into one name per holder.

    A cell names one holder per line, except where a line break falls inside a name
    or where two names run together with no separator at all. The lookup spells those
    out, since nothing in the cell distinguishes them.
    """
    if not value:
        return []
    result = context.lookup("controlling_interest", value)
    names = result.values if result is not None else value.split("\n")
    return [name.lstrip("&").strip() for name in names if name.strip("& ")]


def add_names(
    context: Context, entity: Entity, string: str, splits: list[str]
) -> list[str]:
    """Add the crawler-split names, and file the string for name review."""
    # PDF cells wrap mid-name, which would hide a separator and split one name into
    # several reviews.
    string = squash_spaces(string)
    names = h.multi_split(string, splits)
    entity.add("name", names)
    h.review_names(context, entity, original=h.Names(name=string), llm_cleaning=True)
    return names


def crawl_item(row: dict[str, str | None], context: Context) -> None:
    # We already crawl the federal dataset on another crawler
    sanction_tier = row.pop("nevada_medicaid_sanction_tier")
    if (sanction_tier or "").lower() == "federal":
        return

    entity = context.make("LegalEntity")
    name = row.pop("excluded_providers_entities_and_or_individuals")
    assert name is not None, row
    if name.startswith("Effective "):
        return

    npi = row.pop("sanctioned_excluded_npi")
    entity.id = context.make_id(name, npi)
    names = add_names(context, entity, name, [" aka ", " dba ", " DBA "])
    entity.add("npiCode", (npi or "").split("\n"))
    entity.add("country", "us")

    if associated_entity_name := row.pop("associated_legal_entity"):
        associated_entity = context.make("LegalEntity")
        associated_entity.id = context.make_id(associated_entity_name, entity.id)
        add_names(context, associated_entity, associated_entity_name, [" aka "])
        associated_entity.add("country", "us")

        link = context.make("UnknownLink")
        link.id = context.make_id(entity.id, "related to", associated_entity.id)
        link.add("object", entity)
        link.add("subject", associated_entity)

        context.emit(associated_entity)
        context.emit(link)

    # The source says "controlling interest", not ownership, so this is Control. An
    # individual provider is listed as their own holder, which is no relationship.
    own_names = {slugify(n) for n in names}
    holders = controlling_interest_holders(
        context, row.pop("persons_with_controlling_interest_of_5_or_more")
    )
    for holder in holders:
        if slugify(holder) in own_names:
            continue
        # The column says persons, but a couple of cells name a business.
        controller = context.make("Company" if is_business(holder) else "Person")
        controller.id = context.make_id(holder, entity.id)
        add_names(context, controller, holder, [" aka "])
        controller.add("country", "us")

        control = context.make("Control")
        control.id = context.make_id(entity.id, "control", controller.id)
        control.add("controller", controller)
        control.add("controlled", entity)

        context.emit(control)
        context.emit(controller)

    sanction = h.make_sanction(context, entity)
    sanction.add("provisions", f"Tier: {sanction_tier}")
    h.apply_dates(
        sanction, "startDate", (row.pop("contract_termination_date") or "").split("\n")
    )
    h.apply_date(
        sanction, "endDate", row.pop("nevada_medicaid_sanction_period_end_date")
    )

    is_debarred = h.is_active(sanction)
    if is_debarred:
        entity.add("topics", "debarment")

    context.emit(entity)
    context.emit(sanction)

    context.audit_data(
        row,
        ignore=[
            "oig_exclusion_date",
            "oig_reinstate_date",
            "medicaid_provider",
            "nevada_medicaid_sanction_period",
            "provider_type",
        ],
    )


def page_settings(page: Page) -> tuple[Page, dict[str, Any]]:
    # Find the bottom of the bottom-most rectangle on the page
    bottom = max(page.height - rect["y0"] for rect in page.rects)
    assert bottom < (page.height - 5), (bottom, page.height)
    return page, {"explicit_horizontal_lines": [bottom]}


def crawl_pdf_url(context: Context) -> str:
    pdf_link_xpath = "//a[normalize-space()='NV Exclusion List']"
    doc = zyte_api.fetch_html(
        context, context.data_url, pdf_link_xpath, geolocation="US", absolute_links=True
    )
    url = h.xpath_string(doc, pdf_link_xpath + "/@href")
    assert url is not None, "Could not find PDF URL"
    return url


def crawl(context: Context) -> None:
    _, _, _, path = zyte_api.fetch_resource(
        context, "source.pdf", crawl_pdf_url(context), PDF, geolocation="US"
    )
    context.export_resource(path, PDF, title=context.SOURCE_TITLE)

    for item in h.parse_pdf_table(
        context,
        path,
        headers_per_page=True,
        page_settings=page_settings,
    ):
        crawl_item(item, context)

    assert_all_accepted(context, raise_on_unaccepted=False)
