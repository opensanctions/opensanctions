import re
import shutil
import zipfile
from pathlib import Path
from typing import Any, Literal, NamedTuple
from collections.abc import Iterator

import xlrd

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
# company. Broad on purpose: a cell that turns out to name one party is a quick
# review. "Prop" is matched as a word ("Prop:", "Prop."), not as a prefix of
# "Properties", and "MD" (managing director) in capitals only, not as part of names
# like "Majumdar" or "Md." (Mohammed).
RELATION_MARKER = re.compile(
    r"\bprop\b|proprietor|owner|trust|company|representative|partner|director|chair"
    r"|(?-i:\bMD\b)",
    re.IGNORECASE,
)
# Where an address starts in a name cell, e.g. "(Address :", "( Address:",
# ", Address :", "(Address) :", "(Address -", "[Address at", "(having its address
# at", "[Add:". A cell can list several addresses, each behind its own marker. "Add"
# needs a colon, so names like "Add-Shop E-Retail Limited" stay whole.
ADDRESS_MARKER = re.compile(
    r"\s*[,;(\[]?\s*(?:having\s+(?:its\s+)?)?"
    r"(?:\baddress\)?\s*(?::|-|\bat\b)|\badd\s*:)\s*",
    re.IGNORECASE,
)
# The 4th character of a PAN is the holder type, e.g. P = individual, T = trust.
PAN_PATTERN = re.compile(r"[A-Z]{3}([A-Z])[A-Z]\d{4}[A-Z]")
LLM_MODEL_VERSION = "openai:gpt-5.4"
# Bump when RelatedParties changes incompatibly, to reset existing reviews.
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
    # PAN holder type when the row's PAN may be the organisation's, not the role
    # holder's.
    organisation_pan_type: str | None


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
        organisation_pan_type=None,
    ),
    "trustee": RelationRule(
        flag_organisations=True,
        # A trustee can be a company, e.g. a debenture trustee.
        holder_schema="LegalEntity",
        link_schema="Representation",
        holder_prop="agent",
        organisation_prop="client",
        organisation_schema="Organization",
        organisation_pan_type="T",
    ),
    "partner": RelationRule(
        flag_organisations=False,
        # A partner can be a company or another firm.
        holder_schema="LegalEntity",
        link_schema="Ownership",
        holder_prop="owner",
        organisation_prop="asset",
        organisation_schema="Company",
        organisation_pan_type=None,
    ),
    "director": RelationRule(
        flag_organisations=False,
        # A company director must be an individual (Companies Act 2013, s.149).
        holder_schema="Person",
        link_schema="Directorship",
        holder_prop="director",
        organisation_prop="organization",
        organisation_schema="Company",
        organisation_pan_type=None,
    ),
}

relation_field = Field(
    description=(
        "How the parties named in the cell relate, as written in the cell:\n"
        "- proprietor: an individual and the sole proprietorship firm(s) they own, "
        "if named. The proprietor and all firms are flagged.\n"
        "- trustee: one or more trustees (or a trust's representatives) and the "
        "trust they act for. The trust and all trustees are flagged.\n"
        "- partner: a partner and their partnership firm. Only the partner is "
        "flagged.\n"
        "- director: a director or chairman (incl. managing director or MD, "
        "whole-time or executive director) and their company. Only the director "
        "is flagged.\n"
        "- none: the cell names a single party, or any other relationship (e.g. "
        "a company's proprietary account, unnamed directors or partners). The cell "
        "is kept as one unsplit name."
    )
)
holder_names_field = Field(
    description=(
        "The proprietor, partner or director, or each trustee, as a separate name. "
        "Empty when relation is none."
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


class RelatedParties(BaseModel):
    relation: Literal["proprietor", "trustee", "partner", "director", "none"] = (
        relation_field
    )
    holder_names: list[str] = holder_names_field
    role: str | None = role_field
    organisation_names: list[str] = organisation_names_field


PROMPT = f"""
Extract the parties named in the supplied `Entity / Individual Name` cell of the NSE
debarment list.

Fields:
- relation: {relation_field.description}
- holder_names: {holder_names_field.description}
- role: {role_field.description}
- organisation_names: {organisation_names_field.description}

Rules:
- Preserve the spelling, capitalization, initials, and honorifics of each name exactly
  as written. Do not correct, expand, or invent names.
- Remove only the prose expressing the relationship (e.g. "Proprietor of", "and its
  Trustee, viz.", "represented by", "Partner -", "Managing Director") and punctuation
  or brackets used solely to enclose that prose.
- Leave addresses and relatives' names (e.g. "W/o. ...") out of all names.
"""


def extract_related_parties(
    context: Context,
    entity: Entity,
    name: str,
    source_url: str | None,
) -> Review[RelatedParties]:
    """Request review of a cell naming related parties."""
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
        response_type=RelatedParties,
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


def crawl_related_parties(
    context: Context,
    row: Entity,
    cell: str,
    pan_type: str | None,
    parties: RelatedParties,
    origin: str | None,
) -> list[Entity] | None:
    """Emit the organisations of a related-parties cell and the links to them.

    The row entity becomes the party that holds the row's PAN. Returns the parties
    to flag per RELATION_RULES, or None when the extraction doesn't fit the row, so
    the cell is kept unsplit.
    """
    if parties.relation == "none":
        return None
    rule = RELATION_RULES[parties.relation]
    holders = parties.holder_names
    orgs = parties.organisation_names

    # The names must have the shape of the relation: trustees come in groups, every
    # other cell names one role holder; trustees act for at most one trust. A
    # proprietor may trade under several firms, or the cell may not name the firm at
    # all.
    is_trustee = parties.relation == "trustee"
    holder_count_fits = is_trustee or len(holders) == 1
    org_count_fits = not is_trustee or len(orgs) <= 1
    names_fit_relation = holder_count_fits and org_count_fits

    # Decide which party the row entity becomes. It carries the row's ID and PAN, so
    # it must be the party the PAN belongs to:
    # - An individual's PAN (type P) belongs to a role holder. We use it only if the
    #   cell names exactly one, so we don't assign it to the wrong individual.
    # - Any other PAN type belongs to an organisation. Of our relations, only a trust
    #   holds the row's PAN (type T, see organisation_pan_type), and we use it only
    #   if the cell names exactly one trust.
    # - Without a PAN, the row entity becomes the trust if the cell names exactly
    #   one, and the first role holder otherwise.
    # pan_holder is None when the PAN fits no single party.
    pan_holder: Literal["holder", "organisation"] | None
    if pan_type == "P":
        pan_holder = "holder" if len(holders) == 1 else None
    elif pan_type is not None:
        pan_holder = "organisation" if pan_type == rule.organisation_pan_type else None
    elif rule.organisation_pan_type is not None and orgs:
        pan_holder = "organisation"
    else:
        pan_holder = "holder"
    if pan_holder == "organisation" and len(orgs) != 1:
        pan_holder = None

    # Every relation names at least one role holder; without one there is nothing to
    # split.
    if not holders or not names_fit_relation or pan_holder is None:
        context.log.warning(
            "Related-parties extraction doesn't fit the row",
            entity_id=row.id,
            cell=cell,
            relation=parties.relation,
            holders=holders,
            organisations=orgs,
            pan_type=pan_type,
        )
        return None

    holder_entities: list[Entity] = []
    org_entities: list[Entity] = []
    if pan_holder == "organisation":
        row.add("name", orgs[0], origin=origin)
        org_entities.append(row)
        orgs = []
    else:
        row.add_schema(rule.holder_schema)
        row.add("name", holders[0], origin=origin)
        holder_entities.append(row)
        holders = holders[1:]
    for holder_name in holders:
        holder = context.make(rule.holder_schema)
        holder.id = context.make_id(row.id, holder_name)
        holder.add("name", holder_name, origin=origin)
        holder_entities.append(holder)
    for org_name in orgs:
        org = context.make(rule.organisation_schema)
        org.id = context.make_id(row.id, org_name)
        org.add("name", org_name, origin=origin)
        org_entities.append(org)

    for holder in holder_entities:
        for org in org_entities:
            link = context.make(rule.link_schema)
            link.id = context.make_id(parties.relation, holder.id, org.id)
            link.add(rule.holder_prop, holder, origin=origin)
            link.add(rule.organisation_prop, org, origin=origin)
            link.add("role", parties.role, origin=origin)
            context.emit(link)

    if rule.flag_organisations:
        return [*holder_entities, *org_entities]
    # The row entity is always a role holder here: only trustee rows hold an
    # organisation's PAN, and trusts are flagged.
    for org in org_entities:
        org.add("jurisdiction", "in")
        context.emit(org)
    return holder_entities


def split_addresses(cell: str) -> tuple[str, list[str]]:
    """Split a name cell into the name and the addresses that follow it."""
    name, *parts = ADDRESS_MARKER.split(cell)
    addresses: list[str] = []
    for part in parts:
        # Folio and PAN details trail some addresses.
        address = part.split(", RTA Folio No")[0].strip(" ,")
        # Drop closing brackets left over from the bracket the address opened in.
        while address and address[-1] in ")]":
            opener = "(" if address[-1] == ")" else "["
            if address.count(opener) >= address.count(address[-1]):
                break
            address = address[:-1].rstrip(" ,")
        if address:
            addresses.append(address)
    return name.strip(" ,;"), addresses


def load_sheet(workbook: Any, possible_names: list[str]) -> Any:
    for name in possible_names:
        try:
            return workbook[name]
        except KeyError:
            continue
    raise ValueError("None of the worksheet names exist")


def crawl_item(context: Context, input_dict: dict[str, str | None]) -> None:
    name = input_dict.pop("entity_individual_name")
    pan = input_dict.pop("pan", "")
    if name is None:
        return

    entity = context.make("LegalEntity")
    entity.id = context.make_id(name, pan)

    name, addresses = split_addresses(name)

    pan_match = PAN_PATTERN.fullmatch(pan.strip()) if pan else None
    pan_type = pan_match.group(1) if pan_match is not None else None

    debarreds: list[Entity] | None = None
    if RELATION_MARKER.search(name) is not None:
        review = extract_related_parties(
            context, entity, name, input_dict.get("source_url")
        )
        if not review.accepted:
            # Not emitted until a reviewer accepts how the cell splits.
            return
        debarreds = crawl_related_parties(
            context, entity, name, pan_type, review.extracted_data, review.origin
        )
    if debarreds is None:
        # The cell names one party, but can still carry another name of it, or
        # wording about a role or relative (see names in the yml).
        h.apply_reviewed_name_string(context, entity, string=name)
        debarreds = [entity]

    period = input_dict.pop("period")
    is_revoked = period is not None and "revoked" in period.lower()

    entity.add("address", addresses)
    if pan and "not provided" not in pan.lower():
        entity.add("taxNumber", pan)
    din_cin: str = input_dict.pop("din_cin", None) or ""
    if din_cin and "-" not in din_cin:
        entity.add("description", din_cin)
        entity.add("registrationNumber", din_cin.split(" "))

    nse_circular_no = input_dict.pop("nse_circular_no_for_debarment")
    order_date = input_dict.pop("order_date")
    order_particulars = input_dict.pop("order_particulars")
    assert order_particulars is not None
    urls = [
        input_dict.pop("source_url"),
        input_dict.pop("nse_circular_no_for_debarment_url", None),
    ]

    for debarred in debarreds:
        debarred.add("jurisdiction", "in")
        sanction = h.make_sanction(context, debarred, key=nse_circular_no)
        h.apply_date(sanction, "date", order_date)
        sanction.add("description", "Order Particulars: " + order_particulars)
        sanction.add("duration", period)
        sanction.add("sourceUrl", urls)
        if is_revoked:
            h.apply_date(
                sanction,
                "endDate",
                period,
                # No debarment on the list predates 1990, and debarments can end
                # in the future.
                two_digit_year_base=1990,
            )
        # The risk topic applies only while the debarment is in force. A revocation
        # whose date didn't parse would read as open-ended, so it counts as ended.
        if h.is_active(sanction) and not (is_revoked and not sanction.has("endDate")):
            debarred.add("topics", "debarment")

        context.emit(debarred)
        context.emit(sanction)

    # There is some random data in the 17 and 18 columns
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
