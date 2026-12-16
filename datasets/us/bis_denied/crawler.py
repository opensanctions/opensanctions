import csv
import re

from rigour.mime.types import CSV

from zavod import Context
from zavod import helpers as h

# Program key reused from 'us_trade_csl' for consistency
# Refers to the same BIS Denied Persons List program
PROGRAM_KEY = "US-BIS-DPL"
REGEX_FR_CITATION = re.compile(r"(\d+)\s*F\.?\s?R\.?\s*(\d+)")


def split_first_comma(name_and_address: str) -> tuple[str, str | None]:
    """Legacy splitter on the first comma, retained for unaffected rows and rekeying."""
    parts = name_and_address.split(",", 1)
    name = parts[0].strip()
    address = parts[1].strip() if len(parts) > 1 else None
    return name, address


def split_name_address(
    name_and_address: str, suffixes: set[str]
) -> tuple[str, str | None]:
    """Split `{name}, {street}, {city}, {state}, {country}, {postal}` into `(name, address)`.

    Strips off the trailing four location slots (`city`, `state`, `country`, `postal`)
    first so short location tokens cannot match a name suffix, then re-attaches any
    leading comma-separated segments matching `suffixes` (e.g. `INC.`, `LTD.`, `JR.`)
    back onto the name. Unaffected rows return the exact first-comma split so existing
    entity IDs stay untouched.
    """
    tail_parts = name_and_address.rsplit(", ", 4)
    if len(tail_parts) == 5:
        head = tail_parts[0]
        trailing: str | None = ", ".join(tail_parts[1:]).strip() or None
    else:
        head = name_and_address
        trailing = None

    if "," not in head:
        return split_first_comma(name_and_address)

    first_seg, rest_head = head.split(",", 1)
    name_parts = [first_seg.strip()]
    consumed = False
    while rest_head:
        if "," in rest_head:
            candidate, after = rest_head.split(",", 1)
        else:
            candidate, after = rest_head, ""
        cleaned_candidate = candidate.strip()
        if cleaned_candidate.upper() in suffixes:
            name_parts.append(cleaned_candidate)
            rest_head = after
            consumed = True
        else:
            break

    if not consumed:
        return split_first_comma(name_and_address)

    name = ", ".join(name_parts)
    street = rest_head.strip(" ,")
    if street and trailing:
        address: str | None = f"{street}, {trailing}"
    elif trailing:
        address = trailing
    elif street:
        address = street
    else:
        address = None
    return name, address


def parse_row(context: Context, row: dict[str, str | None], suffixes: set[str]) -> None:
    checksum = h.record_hash(row)
    entity = context.make("LegalEntity")
    name_and_address = row.pop("name_and_address")
    assert name_and_address is not None
    old_name, old_address = split_first_comma(name_and_address)
    old_id = context.make_id(old_name, old_address)
    name, address = split_name_address(name_and_address, suffixes)

    entity.id = context.make_id(name, address)
    if old_id is not None and entity.id is not None and old_id != entity.id:
        context.rekey(old_id, entity.id)
    entity.add("name", name)
    entity.add("notes", row.pop("type_of_denial"))
    address_entity = h.make_address(context, full=address)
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

    raw_suffixes = context.dataset.config.get("name_suffixes", [])
    assert isinstance(raw_suffixes, list)
    suffixes = {str(s).strip().upper() for s in raw_suffixes}

    for row in rows:
        row = {(k.lower()): v for k, v in row.items()}
        parse_row(context, row, suffixes)
