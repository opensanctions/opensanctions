import csv
import re
from typing import Any

from rigour.mime.types import CSV

from zavod import Context
from zavod import helpers as h
from zavod.stateful.review import assert_all_accepted


def crawl_row(context: Context, row: dict[str, str]) -> None:
    register = row.pop("REGISTER_NAME")
    if register != "Banned and Disqualified Organisations":
        raise ValueError(f"Unexpected register name: {register!r}")

    acn = row.pop("BD_ORG_ACN")
    if re.fullmatch(r"\d{9}", acn) is None:
        raise ValueError(f"Unexpected ACN: {acn!r}")
    name = row.pop("BD_ORG_NAME")
    ban_type = row.pop("BD_ORG_TYPE")
    program = context.lookup_value("ban_type", ban_type)
    if program is None:
        raise ValueError(f"Unknown ban type: {ban_type!r}")

    company = context.make("Company")
    # ASIC issues ACNs, so they key the company in a namespace shared across datasets.
    company.id = context.make_slug(acn, prefix="au-acn")
    h.apply_reviewed_names(context, company, original=h.Names(name=name))
    company.add("registrationNumber", acn)
    company.add("jurisdiction", "au")

    start_date = row.pop("BD_ORG_START_DT")
    end_date = row.pop("BD_ORG_END_DT")
    duration = context.lookup_value("ban_end", end_date)
    sanction = h.make_sanction(
        context,
        company,
        key=f"{ban_type} {start_date}",
        program_name=program,
        start_date=start_date,
        # make_sanction raises on an end date that does not parse.
        end_date=end_date if duration is None else None,
    )
    sanction.add("duration", duration)
    sanction.add("sourceUrl", row.pop("BD_ORG_URL"))
    sanction.add("reason", row.pop("BD_ORG_COMMENT"))
    h.finalize_sanction(context, sanction)

    if h.is_active(sanction):
        company.add("topics", "debarment")
    context.emit(sanction)
    context.emit(company)
    context.audit_data(row)


def crawl(context: Context) -> None:
    package = context.fetch_json(context.data_url)
    resources: list[dict[str, Any]] = package["result"]["resources"]
    csv_urls = [res["url"] for res in resources if res["format"] == "CSV"]
    if len(csv_urls) != 1:
        raise ValueError(f"Expected one CSV resource, found: {csv_urls!r}")

    path = context.fetch_resource("source.csv", csv_urls[0])
    context.export_resource(path, CSV, title=context.SOURCE_TITLE)
    with open(path, encoding="utf-8-sig", newline="") as fh:
        for row in csv.DictReader(fh, delimiter="\t"):
            crawl_row(context, row)
    assert_all_accepted(context, raise_on_unaccepted=False)
