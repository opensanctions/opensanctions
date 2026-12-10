import csv
import re
import shutil
from collections import defaultdict
from pathlib import Path

from rigour.mime.types import CSV

from zavod import Context, Entity, helpers as h
from zavod.extract import zyte_api

SANCTIONS_CSV = Path(__file__).parent / "sanctions.csv"
RESOLUTIONS_CSV = Path(__file__).parent / "resolutions.csv"
# A designation is keyed on the resolution that first listed it, e.g. TF-041-0001.
ID_RE = re.compile(r"TF-\d{3}-\d{4}")
# The cards are rendered client-side, well after the document has loaded, so the
# browser has to be told to wait for them rather than snapshotting the empty shell.
RESOLUTION_XPATH = ".//h3[contains(., 'TF-')]"
ACTIONS = [
    {
        "action": "waitForSelector",
        "selector": {"type": "xpath", "value": RESOLUTION_XPATH},
        "timeout": 15,
    },
]


def fetch_news_notices(context: Context) -> dict[str, str]:
    """Map each TF resolution id to the title of its notice in News and Announcements."""
    notices: dict[str, str] = {}
    page = 1
    while True:
        url = f"https://www.amlc.gov.ph/api/news/combined/feed?page={page}&limit=100"
        data = zyte_api.fetch_json(context, url, cache_days=1, geolocation="PH")
        assert data["success"] is True, (url, data)
        for item in data["data"]:
            title = " ".join(item["title"].split())
            # e.g. "Notice of Targeted Financial Sanctions through AMLC Resolution
            # No. TF-119, Series of 2026 in Relation to ..."
            match = re.search(r"AMLC Resolution No\. (TF-\d+)", title, re.IGNORECASE)
            if match is not None:
                notices[match.group(1).upper()] = title
        if page >= data["pagination"]["totalPages"]:
            return notices
        page += 1


def load_resolution_dates() -> dict[str, str]:
    """Map each TF resolution id to its curated AMLC resolution date, if any."""
    with open(RESOLUTIONS_CSV, encoding="utf-8") as fh:
        return {row["resolution_id"]: row["date"] for row in csv.DictReader(fh)}


def crawl_resolutions(context: Context, dates: dict[str, str]) -> None:
    # sanctions.csv is a hand-maintained extraction of the designations in the
    # AMLC's terrorism financing resolutions, so a newly published resolution
    # has to reach a human rather than silently going missing from the dataset.
    # Rewriting resolutions.csv on every run turns one into a reviewable diff: check
    # the new resolution, add its designations to sanctions.csv, then commit both.
    assert context.dataset.url is not None
    # The validator doubles as the guarantee that the list actually rendered.
    doc = zyte_api.fetch_html(
        context,
        context.dataset.url,
        RESOLUTION_XPATH,
        actions=ACTIONS,
        cache_days=1,
        javascript=True,
        geolocation="PH",
    )
    published: dict[str, str] = {}
    for element in h.xpath_elements(doc, RESOLUTION_XPATH):
        # Drop the wrapping quotes; the heading then opens with its resolution id.
        title = h.element_text(element).strip('"')
        published[title.split(" ", 1)[0]] = title
    # Since TF-114, notices appear only under News and Announcements, not on the
    # resolutions page.
    for resolution_id, title in fetch_news_notices(context).items():
        published.setdefault(resolution_id, title)

    with open(RESOLUTIONS_CSV) as fh:
        known = {row["resolution_id"]: row["title"] for row in csv.DictReader(fh)}
    if published != known:
        context.log.warning(
            "Published AMLC resolutions changed. Reconcile sanctions.csv with the "
            "resolutions, then commit it with the updated resolutions.csv.",
            added=sorted(published.keys() - known.keys()),
            removed=sorted(known.keys() - published.keys()),
        )

    with open(RESOLUTIONS_CSV, "w") as fh:
        writer = csv.writer(fh)
        writer.writerow(["resolution_id", "date", "title"])
        # The ids are zero-padded, so this is the newest-first order of the source.
        for resolution_id, title in sorted(published.items(), reverse=True):
            # The dates are curated by hand, so a new resolution starts without one.
            writer.writerow([resolution_id, dates.get(resolution_id, ""), title])


def apply_resolution_date(
    context: Context,
    sanction: Entity,
    prop: str,
    resolution_id: str,
    dates: dict[str, str],
) -> None:
    if resolution_id not in dates:
        raise ValueError(f"Unknown AMLC resolution: {resolution_id!r}")
    date = dates[resolution_id]
    if date == "":
        context.log.warning(
            "AMLC resolution has no date in resolutions.csv",
            resolution_id=resolution_id,
        )
        return
    h.apply_date(sanction, prop, date)


def crawl_designation(
    context: Context,
    designation_id: str,
    rows: list[dict[str, str]],
    dates: dict[str, str],
) -> None:
    """Emit an entity and one Sanction spanning every resolution that lists it.

    Later resolutions restate or maintain earlier designations under the same
    `id`, so the first resolution lists the designation and the later ones amend it.
    """
    # The ids are zero-padded, so this is the order in which the AMLC issued them.
    rows.sort(key=lambda row: row["resolution_id"])
    resolution_ids = [row["resolution_id"] for row in rows]
    if len(set(resolution_ids)) != len(resolution_ids):
        raise ValueError(f"{designation_id}: listed twice by one resolution")
    if not designation_id.startswith(f"{resolution_ids[0]}-"):
        raise ValueError(f"{designation_id}: first listed by {resolution_ids[0]}")

    program = rows[0]["program"]
    entity = context.make("LegalEntity")
    entity.id = context.make_slug(designation_id)
    entity.add("topics", "sanction")
    entity.add("country", "ph")
    sanction = h.make_sanction(
        context,
        entity,
        program_name=program,
        program_key=h.lookup_sanction_program_key(context, program),
    )
    for index, row in enumerate(rows):
        if row.pop("program") != program:
            raise ValueError(f"{designation_id}: listed under several programs")
        name_raw = row.pop("original_string")
        alias = row.pop("alias")
        entity.add("name", row.pop("name").split(";"), original_value=name_raw)
        entity.add(
            "alias", alias.split(";") if alias else None, original_value=name_raw
        )
        entity.add("sourceUrl", row.pop("source_url"))
        entity.add("sourceUrl", row.pop("main_source_url"))
        resolution_id = row.pop("resolution_id")
        sanction.add("program", row.pop("resolution_no"))
        sanction.add("authorityId", resolution_id)
        prop = "listingDate" if index == 0 else "modifiedAt"
        apply_resolution_date(context, sanction, prop, resolution_id, dates)
        context.audit_data(row)

    # Freeze orders take effect immediately on issuance.
    h.finalize_sanction(
        context, sanction, effective_on_listing=True, amendments_dated=True
    )
    context.emit(entity)
    context.emit(sanction)


def crawl(context: Context) -> None:
    path = context.get_resource_path("source.csv")
    shutil.copy(SANCTIONS_CSV, path)
    context.export_resource(path, CSV, context.SOURCE_TITLE)
    dates = load_resolution_dates()
    designations: dict[str, list[dict[str, str]]] = defaultdict(list)
    with open(SANCTIONS_CSV, encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            designation_id = row.pop("id")
            if ID_RE.fullmatch(designation_id) is None:
                raise ValueError(f"Invalid designation id: {designation_id!r}")
            designations[designation_id].append(row)
    for designation_id, rows in designations.items():
        crawl_designation(context, designation_id, rows, dates)
    crawl_resolutions(context, dates)
