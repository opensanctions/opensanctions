import csv
import re
import shutil
from pathlib import Path
from typing import cast

import requests
from rigour.mime.types import CSV

from zavod import Context, helpers as h

LOCAL_PATH = Path(__file__).parent
# One CSV per act, report or designation authority covered by the dataset.
SOURCE_FILES_PATH = LOCAL_PATH / "source_files"
SECTION_1286_FILE = SOURCE_FILES_PATH / "section_1286.csv"
SECTION_353_FILE = SOURCE_FILES_PATH / "section_353.csv"
FR_API_URL = "https://www.federalregister.gov/api/v1/documents.json?conditions[agencies][]=state-department&conditions[term]=nonproliferation+measures&order=newest"
# The Section 1286 lists are published by the DoD Chief Technology Officer as a
# WordPress post per fiscal year, each linking that year's list as a PDF. The
# post slug carries the fiscal year, so a new edition is a new post rather than
# a change to an existing one.
CTO_API_URL = "https://www.cto.mil/wp-json/wp/v2/posts"
CTO_API_PARAMS = {
    "search": "Section 1286",
    "per_page": "20",
    "_fields": "date,link",
}
CTO_CACHE_DAYS = 1
# The Federal Register search is a keyword query that also returns unrelated
# notices. INKSNA notices are generally titled
# "Imposition/Termination/Modification/Lifting of Nonproliferation (Act) Measures ...",
# so match on that phrase to keep every INKSNA event.
FR_NOTICE_TITLE_RE = re.compile(r"nonproliferation (act )?measures", re.IGNORECASE)


def crawl_designation(
    context: Context, rows: list[dict[str, str]], effective_on_listing: bool
) -> None:
    """Emit an entity and one Sanction spanning every edition that lists it.

    The latest edition decides whether the designation still stands, and an
    edition counts as an amendment only if it changes the entry.
    """
    rows.sort(key=lambda row: row["report-date"])
    latest = rows[-1]
    program = latest["program"]
    topics = latest["topics"]
    entity = context.make(latest["schema"])
    entity.id = context.make_slug(latest["name"])
    sanction = h.make_sanction(
        context,
        entity,
        program_name=program,
        program_key=h.lookup_sanction_program_key(context, program),
    )
    h.apply_date(sanction, "listingDate", rows[0]["report-date"])
    start_dates = [row["start-date"] for row in rows if row["start-date"] != ""]
    if len(start_dates) > 0:
        h.apply_date(sanction, "startDate", start_dates[0])
    h.apply_date(sanction, "endDate", latest["end-date"])

    previous: tuple[str, ...] | None = None
    for row in rows:
        report_date = row.pop("report-date")
        entry = (row["aliases"], row["country"], row["reason"])
        if previous is not None and entry != previous:
            h.apply_date(sanction, "modifiedAt", report_date)
        previous = entry
        h.apply_date(sanction, "modifiedAt", row.pop("modified-date"))
        source_urls = h.multi_split(row.pop("source_url"), ";")
        h.apply_name(entity, row.pop("name"))
        entity.add("alias", row.pop("aliases").split(";"))
        entity.add("country", row.pop("country"))
        birth_date = row.pop("birth-date")
        if birth_date != "":
            if row["schema"] != "Person":
                raise ValueError(
                    f"{latest['name']!r}: birth-date given for a {row['schema']}"
                )
            h.apply_date(entity, "birthDate", birth_date)
        entity.add("sourceUrl", source_urls)
        entity.add("notes", row.pop("notes"))
        sanction.add("reason", row.pop("reason"))
        sanction.add("description", f"Published in {report_date} report.")
        sanction.add("authority", row.pop("authority"))
        sanction.add("sourceUrl", source_urls)
        for key in ("schema", "program", "topics", "start-date", "end-date"):
            row.pop(key)
        context.audit_data(row)

    h.finalize_sanction(
        context,
        sanction,
        effective_on_listing=effective_on_listing,
        amendments_dated=True,
    )
    if h.is_active(sanction):
        entity.add("topics", topics)
    elif not sanction.has("endDate"):
        # Named by the act or report, but its measures are not in force yet.
        entity.add("topics", "reg.warn")

    context.emit(entity)
    context.emit(sanction)


def crawl_fr_notices(context: Context) -> None:
    # The ISN component of the US Trade Consolidated Screening List (CSL) is
    # fed from the State Department's nonproliferation sanctions page, which is
    # updated manually and with no guaranteed cadence. In practice, new INKSNA
    # designations published in the Federal Register can take weeks or months
    # to appear in the CSL. This function monitors the FR API directly so that
    # any new notice triggers a warning.
    # If the hash changes, review the new entries in fr_notices.csv: impositions
    # add rows to source_files/inksna.csv, while terminations and modifications
    # change the end-date of existing rows and set their modified-date to the
    # notice's publication date; corrections update the names or
    # identifying details of existing rows. Then commit the updated
    # fr_notices.csv and update the hash in this function.
    h.assert_url_hash(context, FR_API_URL, "59b1efd08f6004a71853a88272d7ff9fb906f7db")
    rows: list[list[str]] = []
    url = FR_API_URL
    while url:
        data = context.fetch_json(url)
        rows.extend(
            [
                doc["document_number"],
                doc["publication_date"],
                doc["html_url"],
                doc["pdf_url"],
            ]
            for doc in data.get("results", [])
            if FR_NOTICE_TITLE_RE.search(doc.get("title", ""))
        )
        url = data.get("next_page_url")

    with open(LOCAL_PATH / "fr_notices.csv", "w") as f:
        writer = csv.writer(f)
        writer.writerow(["document_number", "publication_date", "html_url", "pdf_url"])
        writer.writerows(rows)


def check_section_1286_lists(context: Context) -> None:
    """Warn about published Section 1286 lists that are not in the CSV yet.

    A post is reviewed once one of the documents it links is the source_url of a
    Section 1286 row, so importing a new fiscal-year list mutes its own warning.
    The posts link their PDFs over http while the CSV records them over https,
    so the URLs are compared without their scheme.
    """
    with open(SECTION_1286_FILE, encoding="utf-8", newline="") as fh:
        imported = {
            url.split("://", 1)[-1]
            for row in csv.DictReader(fh)
            for url in h.multi_split(row["source_url"], ";")
        }

    posts = context.fetch_json(
        CTO_API_URL, params=CTO_API_PARAMS, cache_days=CTO_CACHE_DAYS
    )
    # Every known list is still published, so an empty result means the site,
    # the API or the search behaviour has changed.
    if len(posts) == 0:
        context.log.warning("Section 1286 list search returned no posts")

    for post in posts:
        page = context.fetch_html(
            post["link"], cache_days=CTO_CACHE_DAYS, absolute_links=True
        )
        links = h.xpath_elements(page, "//a[@href]")
        urls = [cast(str, link.get("href")) for link in links]
        documents = [url for url in urls if url.lower().endswith(".pdf")]
        if any(url.split("://", 1)[-1] in imported for url in documents):
            continue
        context.log.warning(
            "Unreviewed Section 1286 list",
            url=post["link"],
            date=post["date"],
            documents=documents,
        )


def crawl_source_file(context: Context, source_file: Path) -> None:
    """Emit the entities of one act, report or designation authority."""
    resource_path = context.get_resource_path(source_file.name)
    shutil.copy(source_file, resource_path)
    context.export_resource(
        resource_path, CSV, f"{context.SOURCE_TITLE}: {source_file.name}"
    )

    with open(source_file, encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))

    # Each file covers exactly one legal basis, so that a new act is added as a
    # new file rather than mixed into an existing one.
    programs = {row["program"] for row in rows}
    if len(programs) != 1:
        raise ValueError(f"{source_file.name} covers {len(programs)} programs")

    # An entity is listed at most once per edition of a list: repeated names
    # within an edition mean the source was transcribed twice, or with one row
    # per alias instead of one row per entity.
    seen: set[tuple[str, str]] = set()
    designations: dict[str, list[dict[str, str]]] = {}
    for row in rows:
        listing = (row["report-date"], row["name"])
        if listing in seen:
            raise ValueError(
                f"{source_file.name}: {row['name']!r} listed twice "
                f"in the {row['report-date']!r} edition"
            )
        seen.add(listing)
        # Spelling variants of a name share an entity ID, so group by it.
        entity_id = context.make_slug(row["name"])
        assert entity_id is not None, row["name"]
        designations.setdefault(entity_id, []).append(row)

    # Section 353(c) sanctions each person identified in the report.
    effective_on_listing = source_file == SECTION_353_FILE
    for designation_rows in designations.values():
        crawl_designation(context, designation_rows, effective_on_listing)


def crawl(context: Context) -> None:
    source_files = sorted(SOURCE_FILES_PATH.glob("*.csv"))
    if len(source_files) == 0:
        raise ValueError(f"No source data found in {SOURCE_FILES_PATH}")
    for source_file in source_files:
        crawl_source_file(context, source_file)

    crawl_fr_notices(context)

    try:
        check_section_1286_lists(context)
    except requests.RequestException as exc:
        context.log.warning("Section 1286 list discovery failed", error=str(exc))
