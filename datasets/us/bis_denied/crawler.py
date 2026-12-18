import csv
import re

from pydantic import BaseModel
from rigour.mime.types import CSV
from zavod.extract.llm import run_typed_text_prompt
from zavod.stateful.review import (
    Review,
    TextSourceValue,
    assert_all_accepted,
    review_extraction,
)

from zavod import Context
from zavod import helpers as h

# Program key reused from 'us_trade_csl' for consistency
# Refers to the same BIS Denied Persons List program
PROGRAM_KEY = "US-BIS-DPL"
REGEX_FR_CITATION = re.compile(r"(\d+)\s*F\.?\s?R\.?\s*(\d+)")
LLM_MODEL = "openai:gpt-6.1-terra"
PROMPT = """
This entry has the shape `{name}, {street}, {city}, {state}, {country}, {postal code}`.
Some parts can be missing. The name can contain commas, e.g. `ACME TRADING, INC.` or
`JOHN DOE, JR.`. Return the 0-based character index where the name ends and the
address starts. Return -1 if the entry has no address.
"""


class SplitIndex(BaseModel):
    split_index: int


class NameAddress(BaseModel):
    name: str
    address: str | None = None


def split_first_comma(name_and_address: str) -> tuple[str, str | None]:
    parts = name_and_address.split(",", 1)
    name = parts[0].strip()
    address = parts[1].strip() if len(parts) > 1 else None
    return name, address


def review_name_address(context: Context, name_and_address: str) -> Review[NameAddress]:
    source_value = TextSourceValue(
        key_parts=name_and_address, label="Name and address", text=name_and_address
    )
    prompt_result = run_typed_text_prompt(
        context, PROMPT, source_value.value_string, SplitIndex, model=LLM_MODEL
    )
    split_index = prompt_result.split_index
    if split_index == -1:
        split_index = len(name_and_address)
    split = NameAddress(
        name=name_and_address[:split_index].strip(" ,"),
        address=name_and_address[split_index:].strip(" ,") or None,
    )
    return review_extraction(
        context,
        source_value=source_value,
        original_extraction=split,
        origin=LLM_MODEL,
        default_accepted=True,
    )


def parse_row(context: Context, row: dict[str, str | None]) -> None:
    checksum = h.record_hash(row)
    entity = context.make("LegalEntity")
    name_and_address = row.pop("name_and_address")
    assert name_and_address is not None
    review = review_name_address(context, name_and_address)
    if not review.accepted:
        return

    entity.id = context.make_id(name_and_address)
    legacy_id = context.make_id(*split_first_comma(name_and_address))
    context.rekey(legacy_id, entity.id)
    entity.add("name", review.extracted_data.name, origin=review.origin)
    entity.add("notes", row.pop("type_of_denial"))
    address_entity = h.make_address(context, full=review.extracted_data.address)
    h.copy_address(entity, address_entity)

    citation = row.pop("appropriate_federal_register_citations")
    # We don't link it to the website here, since it's included in the us_trade_csl
    # programs, which is linked to the website.
    sanction = h.make_sanction(context, entity, key=citation, program_key=PROGRAM_KEY)
    sanction.add("program", citation)
    h.apply_date(sanction, "startDate", row.pop("effective_date"))
    h.apply_date(sanction, "endDate", row.pop("expiration_date"))

    # The source has no record IDs. A party can have several rows under one order,
    # so the key needs the full name and address field; rows sharing a key would
    # alternate their checksums and look amended on every run. Renewals append FR
    # citations, so the first one names the original order.
    key = name_and_address
    first_citation = REGEX_FR_CITATION.search(citation or "")
    if first_citation is not None:
        volume, page = first_citation.groups()
        key = f"{name_and_address} {volume} FR {page}"
    h.finalize_sanction(context, sanction, key=key, checksum=checksum)

    if h.is_active(sanction):
        entity.add("topics", "sanction")

    context.emit(entity)
    context.emit(sanction)

    context.audit_data(row)


def crawl(context: Context) -> None:
    doc = context.fetch_html(context.data_url, cache_days=1)
    urls = h.xpath_strings(
        doc, ".//a[contains(normalize-space(.), 'Export as CSV')]/@href"
    )
    assert len(urls) == 1, "Expected exactly one URL"
    url = urls[0]
    path = context.fetch_resource("source.whoknows", url)

    if ".csv" not in url:
        raise Exception(f"No known extension for {path}")
    path = path.rename(path.with_suffix(".csv"))
    with open(path, encoding="utf-8-sig") as infh:
        reader = csv.DictReader(infh)
        fieldnames = reader.fieldnames
    assert fieldnames is not None
    norm_fieldnames: list[str] = []
    for field in fieldnames:
        field = field.lower().replace(" ", "_")
        norm_field = context.lookup_value("columns", field, field)
        assert norm_field is not None
        norm_fieldnames.append(norm_field)
    with open(path, encoding="utf-8-sig") as infh:
        reader = csv.DictReader(infh, fieldnames=norm_fieldnames)
        next(reader)  # Skip header row
        rows = list(reader)

    context.export_resource(path, CSV, title=context.SOURCE_TITLE)

    for row in rows:
        row = {(k.lower()): v for k, v in row.items()}
        parse_row(context, row)

    assert_all_accepted(context, raise_on_unaccepted=False)
