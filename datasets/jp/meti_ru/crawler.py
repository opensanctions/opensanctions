import csv
import re
import shutil
from pathlib import Path
from urllib.parse import urlparse
from typing import Any

import pdfplumber
from lxml import html
from rigour.mime.types import CSV, PDF
from rigour.text.scripts import text_scripts

from zavod import Context, helpers as h
from zavod.extract import zyte_api

SOURCE_URL = "https://www.meti.go.jp/policy/external_economy/trade_control/02_export/17_russia/russia.html"
TRAILING_WHITESPACE_PATTERN = re.compile(r"\s+$", re.MULTILINE)
LOCAL_PATH = Path(__file__).parent
EXPECTED_HASHES = {
    "list_belarus_tokutei.pdf": "cd99cd520f06110ad39f354d6c961fe5c36260e3",
    "250912_list_russia_tokutei.pdf": "16a38c66fe9a05c3acbda50cdca5e93ca420eb83",
    "list_daisangoku_tokutei.pdf": "ea562b3f9aa67ab31f726b11fc82ff2175d2ccc8",
}


def detect_script(context: Context, text: str) -> str | None:
    """
    Detect script in a string. Return 'jpn' or 'eng' if confident, else None.
    Used primarily not to misclassify Chinese names as Japanese.
    """
    scripts = text_scripts(text)
    if not scripts:
        context.log.warning(f"Could not detect script for: {text}")
        return None
    # Japanese: Hiragana or Katakana present
    if "Hiragana" in scripts or "Katakana" in scripts:
        return "jpn"
    # English: Latin alphabet present
    if "Latin" in scripts:
        return "eng"
    # Uncertain: Han characters could be Japanese or Chinese
    return None


def clean_address(raw_address: str) -> list[str]:
    # Remove the 'location' "所在地：" from the start of the string
    cleaned = re.sub(r"^所在地[:：]", "", raw_address).strip()
    # Line breaks are the PDF's text wrapping, not separators. A break after
    # a hyphen splits a hyphenated token such as "Zone-\nFZ".
    cleaned = re.sub(r"-\n\s*", "-", cleaned)
    cleaned = re.sub(r"\s*\n\s*", " ", cleaned)
    # Split into parts by common delimiters
    parts = h.multi_split(cleaned, [" and ", ";"])
    return [p.strip(" ,;") for p in parts if p.strip()]


def split_values(value: str) -> list[str]:
    return [v.strip() for v in value.split(";") if v.strip()]


def crawl_row(context: Context, row: dict[str, Any], seen_ids: set[str]) -> None:
    country = row.pop("country")
    name_jpn_original = row.pop("name_jpn_original")
    aliases_jpn_original = row.pop("aliases_jpn_original")
    name_en_original = row.pop("name_en_original")
    entity_id = context.make_id(country, name_jpn_original, aliases_jpn_original)
    assert entity_id is not None, name_jpn_original
    # TODO: remove after prod run, together with the legacy_id column.
    context.rekey(row.pop("legacy_id"), entity_id)
    if entity_id in seen_ids:
        context.log.warning(
            "Duplicate entity ID: give the rows distinct name text",
            name=name_jpn_original,
        )
    seen_ids.add(entity_id)

    entity = context.make("LegalEntity")
    entity.id = entity_id
    entity.add("country", country)
    entity.add(
        "name",
        row.pop("name_jpn_clean"),
        lang="jpn",
        original_value=name_jpn_original,
    )
    for alias in split_values(row.pop("aliases_jpn_clean")):
        entity.add(
            "alias",
            alias,
            lang=detect_script(context, alias),
            original_value=aliases_jpn_original or name_jpn_original,
        )
    entity.add(
        "name", row.pop("name_en_clean"), lang="eng", original_value=name_en_original
    )
    aliases_en_original = row.pop("aliases_en_original") or name_en_original
    for alias in split_values(row.pop("aliases_en_clean")):
        entity.add("alias", alias, lang="eng", original_value=aliases_en_original)
    address_original = row.pop("address_original")
    for address in clean_address(row.pop("address_clean")):
        entity.add("address", address, original_value=address_original)

    entity.add("sourceUrl", row.pop("source_url"))

    sanction = h.make_sanction(context, entity, end_date=row.pop("removal_date"))
    sanction.add("program", row.pop("program"))
    h.apply_date(sanction, "listingDate", row.pop("designated_date"))
    h.apply_date(sanction, "modifiedAt", row.pop("last_updated"))
    if h.is_active(sanction):
        entity.add("topics", "export.control")
        entity.add("topics", "sanction")

    context.emit(entity)
    context.emit(sanction)

    context.audit_data(row, ["target_country", "notes"])


def save_versioned_data(
    context: Context, content_div: html.Element, pdf_urls: list[str]
) -> None:
    with open(LOCAL_PATH / "page_content.txt", "w") as fh:
        text = html.tostring(
            content_div,
            pretty_print=True,
            method="text",
            encoding="utf-8",
        ).decode("utf-8")
        text = TRAILING_WHITESPACE_PATTERN.sub("", text)
        fh.write(text)

    for pdf_url in pdf_urls:
        pdf_name = Path(urlparse(pdf_url).path).name
        _, _, _, pdf_path = zyte_api.fetch_resource(
            context, pdf_name, pdf_url, expected_media_type=PDF, geolocation="jp"
        )
        if not h.assert_file_hash(pdf_path, EXPECTED_HASHES.get(pdf_name) or ""):
            context.log.warning(
                "Designation list PDF has changed: see the runbook in jp_meti_ru.yml",
                url=pdf_url,
            )

        # Save the text of the PDFs linked to from the page for easy diffing.
        # Commit changes once they're handled.
        with pdfplumber.open(pdf_path) as pdf:
            pdf_text = "\n".join(page.extract_text() for page in pdf.pages)
        # Only write to predefined safe paths
        assert pdf_name in EXPECTED_HASHES, (
            f"Unknown list PDF {pdf_name}: see the runbook in jp_meti_ru.yml"
        )
        txt_name = f"{pdf_name}.txt"
        pdf_text_path = LOCAL_PATH / txt_name
        with open(pdf_text_path, "w") as fh:
            fh.write(pdf_text)


def crawl(context: Context) -> None:
    divs_xpath = ".//div[@id='__main_contents']"
    doc = zyte_api.fetch_html(
        context,
        SOURCE_URL,
        unblock_validator=divs_xpath,
        html_source="httpResponseBody",
        geolocation="jp",
        absolute_links=True,
    )
    content_div = h.xpath_element(doc, divs_xpath)
    # Check hash of the content part of the page
    if not h.assert_dom_hash(content_div, "2070834669f235f5c5132a5870b2428074d90ae4"):
        context.log.warning(
            "METI page content has changed: see the runbook in jp_meti_ru.yml"
        )
    pdf_xpath = ".//a[contains(@href, '.pdf') and contains(@href, 'export/17_russia/') and contains(@href, 'tokutei')]/@href"
    pdf_urls = h.xpath_strings(content_div, pdf_xpath, expect_exactly=3)

    # Update local copy of just the content part of the
    # page to diff easily when there are changes. Commit changes once they're handled.
    save_versioned_data(context, content_div, pdf_urls)

    source_file = LOCAL_PATH / "sanctions.csv"
    resource_path = context.get_resource_path("source.csv")
    shutil.copy(source_file, resource_path)
    context.export_resource(resource_path, CSV, title=context.SOURCE_TITLE)
    with open(source_file, encoding="utf-8", newline="") as fh:
        seen_ids: set[str] = set()
        for row in csv.DictReader(fh):
            crawl_row(context, row, seen_ids)
