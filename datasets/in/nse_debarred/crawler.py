# Each row's "Entity / Individual Name" cell is one debarment, but the cell often
# names more than the debarred party: "Manish Shah (Proprietor of Aneel A & Co)",
# "Mr. Ashwani Khera, director of SGGEL", "X S/o Y". Emitting each name in the
# cell as a debarred entity would flag parties the order didn't debar. So we
# extract the relation between the names, debar only the parties the
# relation makes liable (RELATION_RULES), and link the rest:
# - Role holders (proprietors, trustees, partners, directors) are debarred.
# - A sole proprietorship has no legal personality apart from its proprietor,
#   so the firm is debarred with them. So is a trust acting through its trustees.
# - A partnership firm or a company is not: a director or partner is debarred
#   in person. Where SEBI also debarred the company, the source lists it in a row
#   of its own (e.g. "S. G. Global Exports Ltd.(SGGEL)").
# - Relatives named to identify a person (S/o, W/o, D/o) aren't emitted.
# - A firm with people in brackets, e.g. "Alka Diamond (Gopal Verma)", doesn't say
#   how they relate. The source lists them together as the debarred party, so we
#   can't tell one apart and debar both.

import calendar
import re
import shutil
import zipfile
from datetime import date
from pathlib import Path
from typing import Any, Literal, NamedTuple
from collections.abc import Iterator

import xlrd

from normality import squash_spaces
from pydantic import BaseModel, Field
from rigour.mime.types import XLSX, XLS
import openpyxl

from zavod import Context, helpers as h
from zavod.entity import Entity
from zavod.extract import zyte_api
from zavod.extract.llm import run_typed_text_prompt
from zavod.stateful.review import (
    Review,
    TextSourceValue,
    assert_all_accepted,
    review_extraction,
)

SEBI_DEBARRMENT_URL = "https://nsearchives.nseindia.com/content/press/prs_ra_sebi.xls"
OTHER_DEBARRMENT_URL = (
    "https://nsearchives.nseindia.com/content/press/prs_ra_others.xls"
)

# Pre-filter for cells that may name a role holder together with a firm, trust or
# company, or carry an address ("Address:", "Add:") with folio and PAN details.
# Broad on purpose: a cell that turns out to name one party is a quick review.
# "Prop" is matched as a word ("Prop:", "Prop."), not as a prefix of "Properties",
# and "MD" (managing director) in capitals only, not as part of names like
# "Majumdar" or "Md." (Mohammed).
EXTRACTION_MARKER = re.compile(
    r"\bprop\b|proprietor|owner|trust|company|representative|partner|director|chair"
    r"|(?-i:\bMD\b)|address|\badd\s*:|rta folio"
    # A bracket opening with two capitalised words, e.g. a person after a firm in
    # "Alka Diamond (Gopal Verma)".
    r"|\(\s*(?-i:[A-Z][a-z]+\.?\s+[A-Z])",
    re.IGNORECASE,
)
# The 4th character of a PAN is the holder type, e.g. P = individual, T = trust.
PAN_PATTERN = re.compile(r"[A-Z]{5}\d{4}[A-Z]")
LLM_MODEL_VERSION = "openai:gpt-5.4"
# Bump when NameCellExtraction changes incompatibly, to reset existing reviews.
CRAWLER_VERSION = 2


class RelationRule(NamedTuple):
    # A relation links a role holder (the proprietor, trustee, partner or director)
    # to an organisation (the firm, trust or company): holder_prop and
    # organisation_prop are the link_schema properties pointing to each.
    # Whether an action against the role holder also flags the organisation.
    flag_organisations: bool
    # Person where the role can only be held by an individual, else LegalEntity.
    holder_schema: str
    link_schema: str
    holder_prop: str
    organisation_prop: str
    organisation_schema: str


# A sole proprietorship is the proprietor's trade name, and a trust acts only through
# its trustees; neither is a legal person of its own under Indian law, so an action
# against one is an action against the other. A company is a legal person separate
# from its directors, and a partnership firm stands for all its partners, not only
# the one named, so only the role holder is flagged for those.
RELATION_RULES = {
    "proprietor": RelationRule(
        flag_organisations=True,
        # A sole proprietor is always an individual.
        holder_schema="Person",
        link_schema="Ownership",
        holder_prop="owner",
        organisation_prop="asset",
        organisation_schema="Company",
    ),
    "trustee": RelationRule(
        flag_organisations=True,
        # A trustee can be a company, e.g. a debenture trustee.
        holder_schema="LegalEntity",
        link_schema="Representation",
        holder_prop="agent",
        organisation_prop="client",
        organisation_schema="Organization",
    ),
    "partner": RelationRule(
        flag_organisations=False,
        # A partner can be a company or another firm.
        holder_schema="LegalEntity",
        link_schema="Ownership",
        holder_prop="owner",
        organisation_prop="asset",
        organisation_schema="Company",
    ),
    "director": RelationRule(
        flag_organisations=False,
        # A company director must be an individual (Companies Act 2013, s.149).
        holder_schema="Person",
        link_schema="Directorship",
        holder_prop="director",
        organisation_prop="organization",
        organisation_schema="Company",
    ),
    "unspecified": RelationRule(
        flag_organisations=True,
        holder_schema="LegalEntity",
        link_schema="UnknownLink",
        holder_prop="subject",
        organisation_prop="object",
        organisation_schema="LegalEntity",
    ),
}

relation_field = Field(
    description=(
        "How the people and organisations named in the cell relate, as written in "
        "the cell:\n"
        "- proprietor: an individual and the sole proprietorship firm(s) they own, "
        "if named. The proprietor and all firms are flagged.\n"
        "- trustee: one or more trustees (or a trust's representatives) and the "
        "trust they act for. The trust and all trustees are flagged.\n"
        "- partner: a partner and their partnership firm. Only the partner is "
        "flagged.\n"
        "- director: a director or chairman (incl. managing director or MD, "
        "whole-time or executive director) and their company. Only the director "
        "is flagged.\n"
        "- unspecified: an organisation followed by one or more people in "
        "brackets, without wording that says how they relate, e.g. 'Alka Diamond "
        "(Gopal Verma)'. The organisation and all people are flagged.\n"
        "- none: the cell names a single party, or any other relationship (e.g. "
        "a company's proprietary account, unnamed directors or partners)."
    )
)
holder_names_field = Field(
    description=(
        "The proprietor, partner or director, or each trustee or bracketed person, "
        "as a separate name. "
        "When relation is none, the one party the cell names."
    )
)
role_field = Field(
    description=(
        "The role holders' role as the cell words it, e.g. 'Sole Proprietor', "
        "'Trustee', 'Chairman & Managing Director'. Spell out abbreviations (e.g. "
        "'Prop.' as 'Proprietor', 'MD' as 'Managing Director'). Empty when relation "
        "is none or the cell doesn't word the role."
    )
)
organisation_names_field = Field(
    description=(
        "The firm, trust or company, each as a separate name. Empty when relation is "
        "none, or when the cell doesn't name the organisation (e.g. "
        "'Mr. X, Director', 'Mr. X, Sole Proprietor' or trustees without their "
        "trust)."
    )
)
addresses_field = Field(
    description=(
        "Each address given in the cell, without the 'Address:' label, the brackets "
        "around it, or the folio number and PAN that follow it."
    )
)
pan_field = Field(
    description=(
        "The PAN given in the cell (e.g. 'PAN : ABCDE1234F'), or empty if the cell "
        "gives none or only a placeholder like '--'."
    )
)


class NameCellExtraction(BaseModel):
    relation: Literal[
        "proprietor", "trustee", "partner", "director", "unspecified", "none"
    ] = relation_field
    holder_names: list[str] = holder_names_field
    role: str | None = role_field
    organisation_names: list[str] = organisation_names_field
    addresses: list[str] = addresses_field
    pan: str | None = pan_field


PROMPT = f"""
Extract the people and organisations named in the supplied `Entity / Individual
Name` cell of the NSE debarment list, and the addresses and PAN given with them.

Fields:
- relation: {relation_field.description}
- holder_names: {holder_names_field.description}
- role: {role_field.description}
- organisation_names: {organisation_names_field.description}
- addresses: {addresses_field.description}
- pan: {pan_field.description}

Rules:
- Preserve the spelling, capitalization, initials, and honorifics of each name exactly
  as written. Do not correct, expand, or invent names.
- Remove only the prose expressing the relationship (e.g. "Proprietor of", "and its
  Trustee, viz.", "represented by", "Partner -", "Managing Director") and punctuation
  or brackets used solely to enclose that prose.
- Leave addresses, folio numbers, PANs and relatives' names (e.g. "W/o. ...") out
  of all names.
- Keep the other names of one party (e.g. "formerly ...", "now known as ...",
  "erstwhile ...", an abbreviation) together with its name, wording included, as
  one name. They are not separate parties.
"""


def extract_name_cell(
    context: Context,
    entity: Entity,
    name: str,
    source_url: str | None,
) -> Review[NameCellExtraction]:
    """Request review of what a name cell holds: names, relation, addresses, PAN."""
    source_value = TextSourceValue(
        key_parts=name,
        label="Entity / Individual Name column",
        text=name,
        url=source_url,
    )
    extraction = run_typed_text_prompt(
        context,
        prompt=PROMPT,
        string=source_value.value_string,
        response_type=NameCellExtraction,
        model=LLM_MODEL_VERSION,
    )
    review = review_extraction(
        context,
        source_value=source_value,
        original_extraction=extraction,
        origin=LLM_MODEL_VERSION,
        crawler_version=CRAWLER_VERSION,
    )
    review.link_entity(context, entity)
    return review


class Debarment(NamedTuple):
    """The debarment order of a row, which applies to every debarred party."""

    circular_no: str | None
    order_date: str | None
    order_particulars: str
    period: str | None
    urls: list[str | None]


def emit_debarred(context: Context, entity: Entity, debarment: Debarment) -> None:
    """Emit a debarred party with its sanction."""
    entity.add("jurisdiction", "in")
    sanction = h.make_sanction(context, entity, key=debarment.circular_no)
    # One order can be announced in several circulars, e.g. "NSE/INVG/66593;NSE/INVG/75492".
    for circular_no in h.multi_split(debarment.circular_no, [";"]):
        sanction.add("authorityId", circular_no)
    h.apply_date(sanction, "date", debarment.order_date)
    sanction.add("description", debarment.order_particulars)
    sanction.add("duration", debarment.period)
    sanction.add("sourceUrl", debarment.urls)
    apply_period(context, sanction, debarment.period)
    h.finalize_sanction(context, sanction)
    # The risk topic applies only while the debarment is in force. A revocation
    # always ends it, even when its date is missing or didn't parse.
    is_revoked = debarment.period is not None and "revok" in debarment.period.lower()
    if not is_revoked and h.is_active(sanction):
        entity.add("topics", "debarment")
    context.emit(entity)
    context.emit(sanction)


def fits_relation(context: Context, cell: str, extraction: NameCellExtraction) -> bool:
    """Whether the names of a name cell extraction have the shape of its relation.

    A cell without a relation names one party and no organisation; trustees come
    in groups and act for at most one trust; people in brackets follow one
    organisation; every other relation names one role holder. A proprietor may trade under several firms, or the cell may not name
    the firm at all.
    """
    holders = extraction.holder_names
    orgs = extraction.organisation_names
    if extraction.relation == "none":
        fits = len(holders) == 1 and len(orgs) == 0
    elif extraction.relation == "trustee":
        fits = len(holders) >= 1 and len(orgs) <= 1
    elif extraction.relation == "unspecified":
        fits = len(holders) >= 1 and len(orgs) == 1
    else:
        fits = len(holders) == 1
    if not fits:
        context.log.warning(
            "Name cell extraction doesn't fit the relation",
            cell=cell,
            relation=extraction.relation,
            holders=holders,
            organisations=orgs,
        )
    return fits


def crawl_other_parties(
    context: Context,
    primary: Entity,
    rule: RelationRule,
    extraction: NameCellExtraction,
    organisation_pan: str | None,
    origin: str | None,
    debarment: Debarment,
) -> None:
    """Emit the other role holders and the organisations of a name cell's relation.

    The primary entity is the first role holder. All role holders are debarred, and
    the organisations as well where the relation's rule flags them.
    """
    holders = [primary]
    for holder_name in extraction.holder_names[1:]:
        holder = context.make(rule.holder_schema)
        holder.id = context.make_id(primary.id, holder_name)
        h.apply_reviewed_name_string(context, holder, string=holder_name)
        emit_debarred(context, holder, debarment)
        holders.append(holder)

    for org_name in extraction.organisation_names:
        org = context.make(rule.organisation_schema)
        org.id = context.make_id(primary.id, org_name)
        h.apply_reviewed_name_string(context, org, string=org_name)
        org.add("taxNumber", organisation_pan)
        if rule.flag_organisations:
            emit_debarred(context, org, debarment)
        else:
            org.add("jurisdiction", "in")
            context.emit(org)

        for holder in holders:
            link = context.make(rule.link_schema)
            link.id = context.make_id(extraction.relation, holder.id, org.id)
            link.add(rule.holder_prop, holder, origin=origin)
            link.add(rule.organisation_prop, org, origin=origin)
            link.add("role", extraction.role, origin=origin)
            context.emit(link)


def add_months(day: date, months: int) -> date:
    """Add calendar months to a date, clamping to the end of a shorter month."""
    month_index = day.month - 1 + months
    year, month = day.year + month_index // 12, month_index % 12 + 1
    return date(year, month, min(day.day, calendar.monthrange(year, month)[1]))


def apply_period(context: Context, sanction: Entity, period: str | None) -> None:
    """Set the end date of a debarment from the period column."""
    if period is None:
        return
    text = squash_spaces(period).lower()
    # A revocation ("revok" also matches misspellings like "REVOKDE") or "Debarred
    # till <date>" gives the end date (see dates in the yml).
    if "revok" in text or text.startswith("debarred till"):
        # No debarment on the list predates 1990, and debarments can end in the future.
        h.apply_date(sanction, "endDate", period, two_digit_year_base=1990)
        return
    # Open-ended. "Debarred on <date>" gives the start, a day before the order.
    if text.startswith(("till further order", "debarred on")):
        return
    # A fixed term from the order date: "3 Years", "1 Years 6 Months", or in the
    # SEBI sheet a bare number of months, e.g. 48 or 120.
    match = re.fullmatch(
        r"(?:(\d+) years?)? ?(?:(\d+) months?)?(?: \(debarrment completed\))?", text
    )
    if text.isdigit():
        months = int(text)
    elif match is not None and (match.group(1) or match.group(2)):
        months = int(match.group(1) or 0) * 12 + int(match.group(2) or 0)
    else:
        context.log.warning("Unknown debarment period", period=period)
        return
    order_date = sanction.first("date")
    assert order_date is not None, period
    # Raises on a partial date, which would make the end date meaningless.
    end_date = add_months(date.fromisoformat(order_date), months)
    h.apply_date(sanction, "endDate", end_date)


def clean_pan(value: str | None) -> str | None:
    """A well-formed PAN, or None for placeholders ("PAN Not Provided", "NA"),
    truncated PANs or other IDs put in the PAN column."""
    if value is None:
        return None
    pan = value.strip().upper()
    return pan if PAN_PATTERN.fullmatch(pan) is not None else None


def load_sheet(workbook: Any, possible_names: list[str]) -> Any:
    for name in possible_names:
        try:
            return workbook[name]
        except KeyError:
            continue
    raise ValueError("None of the worksheet names exist")


def crawl_item(context: Context, input_dict: dict[str, str | None]) -> None:
    cell = input_dict.pop("entity_individual_name")
    if cell is None:
        return
    pan = input_dict.pop("pan")
    source_url = input_dict.pop("source_url")
    order_particulars = input_dict.pop("order_particulars")
    assert order_particulars is not None
    debarment = Debarment(
        circular_no=input_dict.pop("nse_circular_no_for_debarment"),
        order_date=input_dict.pop("order_date"),
        order_particulars=order_particulars,
        period=input_dict.pop("period"),
        urls=[source_url, input_dict.pop("nse_circular_no_for_debarment_url", None)],
    )
    # A director's DIN (8 digits) or a company's CIN (21 characters). The sheet
    # stores DINs as numbers, which drops their leading zeros, and some CINs carry a
    # stray space. See type.identifier in the yml for the ones beyond repair.
    din_cin = (input_dict.pop("din_cin") or "").replace(" ", "")
    if din_cin.isdigit():
        din_cin = din_cin.zfill(8)
    tax_number = clean_pan(pan)

    # The primary entity carries the row's ID, PAN, DIN/CIN and addresses: the
    # cell's only party, or the first role holder of a relation.
    primary = context.make("LegalEntity")
    primary.id = context.make_id(cell, pan)

    # Whether the cell names one party or a relation between several.
    name = cell
    extraction: NameCellExtraction | None = None
    origin: str | None = None
    rule: RelationRule | None = None
    if EXTRACTION_MARKER.search(cell) is not None:
        review = extract_name_cell(context, primary, cell, source_url)
        if not review.accepted:
            # Not emitted until a reviewer accepts how the cell splits.
            return
        extraction = review.extracted_data
        origin = review.origin
        # The cell's PAN repeats the PAN column where both are given.
        if tax_number is None:
            tax_number = clean_pan(extraction.pan)
        # An extraction that doesn't fit its relation keeps the cell unsplit.
        if fits_relation(context, cell, extraction):
            if extraction.relation == "none":
                # Without its addresses, folio numbers and PAN.
                name = extraction.holder_names[0]
            else:
                rule = RELATION_RULES[extraction.relation]

    organisation_pan: str | None = None
    if extraction is None or rule is None:
        # The cell names one party, but can still carry another name of it, or
        # wording about a role or relative (see names in the yml).
        h.apply_reviewed_name_string(context, primary, string=name)
        primary.add("taxNumber", tax_number)
    else:
        primary.add_schema(rule.holder_schema)
        h.apply_reviewed_name_string(
            context, primary, string=extraction.holder_names[0]
        )
        # An individual's PAN (P) belongs to a role holder, any other type to an
        # organisation. We use it only if the cell names exactly one party of that
        # kind, so we don't assign it to the wrong one.
        is_individual = tax_number is not None and tax_number[3] == "P"
        if is_individual and len(extraction.holder_names) == 1:
            primary.add("taxNumber", tax_number)
        elif (
            tax_number is not None
            and not is_individual
            and len(extraction.organisation_names) == 1
        ):
            organisation_pan = tax_number
        elif tax_number is not None:
            context.log.info(
                "PAN fits no single party of the cell, dropping it",
                entity_id=primary.id,
                cell=cell,
                pan=tax_number,
            )

    if extraction is not None:
        primary.add("address", extraction.addresses, origin=origin)
    if din_cin not in ("", "-"):
        primary.add("registrationNumber", din_cin)
    emit_debarred(context, primary, debarment)

    if extraction is not None and rule is not None:
        crawl_other_parties(
            context, primary, rule, extraction, organisation_pan, origin, debarment
        )

    context.audit_data(
        input_dict,
        ignore=[
            "date_of_nse_circular",
            "symbol",
            "date_of_nse_circular_for_revocation",
            "date_of_nse_circular_url",
            "nse_circular_no_for_revocation_url",
            "nse_circular_no_for_revocation",
        ],
    )


def parse_xls_or_xlsx_sheet_from_url(
    context: Context, url: str, filename: str
) -> Iterator[dict[str, str | None]]:
    _, _, _, filepath_tmp = zyte_api.fetch_resource(
        context, filename=f"{filename}.temp", url=url, geolocation="in"
    )
    # XLSX is a zipfile internally, sniff for that to detect mimetype
    if zipfile.is_zipfile(filepath_tmp):
        filepath = Path(
            shutil.move(filepath_tmp, context.get_resource_path(f"{filename}.xlsx"))
        )
        mimetype = XLSX
        workbook = openpyxl.load_workbook(filepath)
        # One of the sheets is named "Sheet1" and the other is named "Working" in separate files
        sheet = load_sheet(workbook, ["Sheet1", "Working"])
        items = h.parse_xlsx_sheet_openpyxl(context, sheet, extract_links=True)
    else:
        filepath = Path(
            shutil.move(filepath_tmp, context.get_resource_path(f"{filename}.xls"))
        )
        mimetype = XLS
        items = h.parse_xls_sheet(context, xlrd.open_workbook(str(filepath))["Sheet1"])

    context.export_resource(filepath, mimetype, title=context.SOURCE_TITLE)
    return items


def crawl(context: Context) -> None:
    items: list[dict[str, str | None]] = []

    for item in parse_xls_or_xlsx_sheet_from_url(
        context, SEBI_DEBARRMENT_URL, filename="sebi"
    ):
        item["source_url"] = SEBI_DEBARRMENT_URL
        items.append(item)

    for item in parse_xls_or_xlsx_sheet_from_url(
        context, OTHER_DEBARRMENT_URL, filename="other"
    ):
        item["source_url"] = OTHER_DEBARRMENT_URL
        items.append(item)

    for item in items:
        # Fill down
        if item.get("order_date"):
            order_date = item.get("order_date")
        else:
            item["order_date"] = order_date

        if item.get("order_particulars"):
            particulars = item.get("order_particulars")
            nse_circular_num = item.get("nse_circular_no_for_debarment")
        else:
            item["order_particulars"] = particulars
            item["nse_circular_no_for_debarment"] = nse_circular_num

        crawl_item(context, item)

    # Rows awaiting a relation review are left out, and names awaiting a name review
    # keep their original form; neither should block publication of this daily
    # dataset.
    assert_all_accepted(context, raise_on_unaccepted=False)
