"""Suppliers barred from public tenders under Taiwan's Government Procurement Act."""

import json
import re
from typing import Any

from zavod import Context
from zavod import helpers as h

# The list also holds sole proprietorships and licensed professionals, whose
# registered name is often a person's name. Only incorporated or association
# style names are emitted.
ORGANIZATION_MARKERS = ("公司", "合作社", "財團法人", "社團法人")
ROC_DATE = re.compile(r"^(\d{2,3})(\d{2})(\d{2}) \d{2}:\d{2}$")

# Personal data (responsible person, contacts) and free text that can name
# people are deliberately not read.
IGNORE = [
    "Supplier_Principal",
    "Supplier_Principal_ID",
    "Contact_person",
    "Contact_No",
    "Appeal_Result",
    "Crime_Info",
    "Judgment_Doc_No",
    "Remark",
    "Suitable_Law",
    "Announce_Agency_No",
    "Announce_Agency_Address",
    "Effective_Duration",
]


def roc_date(value: str) -> str | None:
    """Convert a Republic of China calendar date such as `1151225 00:00`."""
    if value.strip() == "":
        return None
    match = ROC_DATE.match(value)
    assert match is not None, f"Unexpected date: {value!r}"
    year, month, day = match.groups()
    return f"{int(year) + 1911:04d}-{month}-{day}"


def crawl_notice(context: Context, notice: dict[str, Any]) -> bool:
    """Emit one notice. Returns False if the supplier is not an organization."""
    name = notice.pop("Corporation_Name").strip()
    if not any(marker in name for marker in ORGANIZATION_MARKERS):
        return False

    # A JSON number in most rows, so leading zeros are lost.
    number = str(notice.pop("Corporation_Number")).strip().zfill(8)
    assert number.isdigit() and len(number) == 8, f"Business number: {number!r}"

    entity = context.make("Company" if "公司" in name else "Organization")
    entity.id = context.make_slug(number)
    entity.add("registrationNumber", number)
    entity.add("name", name, lang="zho")
    entity.add("address", notice.pop("Corporation_Address"), lang="zho")
    entity.add("country", notice.pop("Corporation_Country"))
    entity.add("jurisdiction", "tw")
    entity.add("topics", "debarment")

    case_no = notice.pop("Case_no")
    agency = notice.pop("Announce_Agency_Name")
    clause = notice.pop("GPA101_Caluse")
    start = roc_date(notice.pop("Effective_Date"))
    sanction = h.make_sanction(
        context,
        entity,
        key=context.make_id(agency, case_no, clause, start),
        start_date=start,
        end_date=roc_date(notice.pop("Expire_Date")),
    )
    sanction.add("authority", agency, lang="zho")
    sanction.add("authorityId", case_no)
    sanction.add("reason", clause, lang="zho")
    sanction.add("reason", notice.pop("Case_Name"), lang="zho")
    sanction.add("listingDate", roc_date(notice.pop("Origional_Announce_Date")))
    sanction.add("modifiedAt", roc_date(notice.pop("Announce_Date")))

    context.emit(entity)
    context.emit(sanction)
    context.audit_data(notice, ignore=IGNORE)
    return True


def crawl(context: Context) -> None:
    path = context.fetch_resource("source.json", context.data_url)
    context.export_resource(path, "application/json", title=context.SOURCE_TITLE)
    with open(path, encoding="utf-8-sig") as fh:
        notices = json.load(fh)["Rvlmd_List"]["Rvlmd"]

    skipped = 0
    for notice in notices:
        if not crawl_notice(context, notice):
            skipped += 1
    context.log.info("Skipped suppliers that are not organizations", count=skipped)
