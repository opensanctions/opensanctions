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
NAMES_PATTERN = re.compile(
    r"""
    ^\d+\s*                     # Match and ignore leading number and optional whitespace
    (?P<main>[^（）]+?)         # Capture the main name, select lazily
    \s*                         # Allow optional space before parentheses
    （別称、                    # Opening parenthesis with '別称、' indicating the start of aliases
    (?P<aliases>[^）]+)        # Capture aliases content inside the parentheses
    ）                         # Must-have closing parenthesis for valid matches
    $                           # End of line
""",
    re.VERBOSE | re.MULTILINE,
)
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


def split_aliases(context: Context, raw_aliases: str) -> list[tuple[str, str | None]]:
    """Split and detect script for a semicolon-separated string of aliases.

    Returns a list of (alias, lang) tuples.
    """
    result = []
    for alias in re.split(r"、|及び|;", raw_aliases):
        alias = alias.strip()
        if alias:
            result.append((alias, detect_script(context, alias)))
    return result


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


def clean_name_en(data_string: str) -> tuple[str, list[str]]:
    # Split the string to separate the primary name from aliases
    if "a.k.a." in data_string:
        parts = data_string.split("a.k.a.")
    elif "the following" in data_string:
        parts = data_string.split("the following")
    else:
        # Default: Return the data string as the name with no aliases
        return data_string.strip(), []

    clean_name = parts[0].strip().rstrip(",").rstrip(".").removesuffix("a.k.a")
    aliases = []
    if len(parts) > 1:
        aliases_part = parts[1]
        aliases = re.findall(r"[-—]([^;\n]+)(?:;|\.|\n| and |$)", aliases_part)
        aliases = [alias.strip().rstrip(".").rstrip(",") for alias in aliases]

    return clean_name, aliases


def clean_name_raw(
    context: Context, name_jpn: str, row: dict[str, Any]
) -> tuple[str, list[tuple[str, str | None]]]:
    """Clean the raw name field, extracting the main name and any aliases.

    Returns a tuple of (main_name, aliases)."""
    main_name = ""
    aliases = []

    # Attempt to match the entire name
    match = NAMES_PATTERN.fullmatch(name_jpn)
    if match:
        main_name = match.group("main").strip()
        aliases_raw = match.group("aliases") or ""
        aliases.extend(split_aliases(context, aliases_raw))
    # Check for cases that require manual processing
    if main_name == "" and not aliases:
        # Identify complex cases with certain characters
        if any(char in name_jpn for char in ["（", "、", ")", "）"]):
            main_name = row.pop("name_jpn_cleaned")
            aliases_raw = row.pop("aliases_jpn_cleaned")
            aliases.extend(split_aliases(context, aliases_raw))
        else:
            # Remove leading numbers for cases with names only
            # (e.g. '4 株式会社コンペル')
            name_jpn = re.sub(r"^\d+\s*", "", name_jpn)
            # Use cleaned fields if available
            cleaned_name = row.pop("name_jpn_cleaned", "").strip()
            aliases_raw = row.pop("aliases_jpn_cleaned", "").strip()
            main_name = cleaned_name if cleaned_name else name_jpn.strip()
            aliases.extend(split_aliases(context, aliases_raw))

    if not main_name:
        context.log.warning(
            f"Entry needs manual processing: {name_jpn}. Fill name_jpn_cleaned in sanctions.csv."
        )

    return main_name, aliases


def crawl_row(context: Context, row: dict[str, Any]) -> None:
    name_jpn = row.pop("name_raw")
    name_en = row.pop("name_en")
    address = clean_address(row.pop("address"))

    entity = context.make("LegalEntity")
    entity.id = context.make_id(name_jpn, name_en)
    # Japanese name and alias cleanup
    name_jpn_clean, aliases_jpn = clean_name_raw(context, name_jpn, row)
    entity.add("name", name_jpn_clean, lang="jpn")
    for alias, lang in aliases_jpn:
        entity.add("alias", alias, lang=lang)
    # English name and alias cleanup
    name_en_clean, aliases = clean_name_en(name_en)
    entity.add("name", name_en_clean, lang="eng")
    for alias in aliases:
        entity.add("alias", alias, lang="eng")
    for a in h.multi_split(address, [" and "]):
        entity.add("address", a)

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

    context.audit_data(
        row,
        [
            "target_country",
            "auto-translated",
        ],
    )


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
        pdf_text = ""
        with pdfplumber.open(pdf_path) as pdf:
            for page in pdf.pages:
                pdf_text += page.extract_text()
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
        for row in csv.DictReader(fh):
            crawl_row(context, row)
