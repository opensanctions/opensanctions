import csv
import json
import re
from uuid import uuid4

import datapatch
from lxml import etree, html
from rigour.mime.types import CSV
from zavod.extract.names.clean import Names
from zavod.extract import zyte_api
from zavod.stateful.review import (
    assert_all_accepted,
)

from zavod import Context, Entity
from zavod import helpers as h

OCTET_STREAM = "application/octet-stream"
# trade.gov.tw bans Zyte requests from other locations.
GEOLOCATION = "TW"
# The document table on the dataset page is filled in by JS from this endpoint.
# When Zyte renders the page in a browser, trade.gov.tw blocks the page's scripts,
# so the table stays empty. We fetch the endpoint directly instead, and check that
# the page would still make this request: the URL is built by the script hashed
# in TABLE_SCRIPT_HASH from the values of the hidden inputs in TABLE_PAGE_STATE.
# The endpoint returns an empty table to requests without the ASP.NET session
# cookie that the dataset page sets, so both requests share a Zyte session.
TABLE_URL = (
    "https://www.trade.gov.tw/App_Ashx/getDataByNodeidEn.ashx"
    "?nodeID=298&keyword=&calendarTo=&calendarFrom=&datatime=all&pageindex=0"
)
TABLE_SCRIPT_HASH = "f2935a4f6b11ed76154e323f92b47a5ae6fa74e1"
TABLE_PAGE_STATE = {
    "ContentPlaceHolder1_hidKeyword": "",
    "ContentPlaceHolder1_hidcalendarTo": "",
    "ContentPlaceHolder1_hidcalendarFrom": "",
    "ContentPlaceHolder1_hidDateRange": "",
    "ContentPlaceHolder1_start": "0",
}
ADDRESS_SPLITS = [
    "Branch Office 1:",
    "Branch Office 2:",
    "Branch Office 3:",
    "Branch Office 4:",
    "Branch Office 5:",
    "Branch Office 6:",
    "Branch Office 7:",
    "Branch Office 8:",
    "Branch Office 9:",
    "Branch Office 10:",
    "Branch Office 11:",
    "Branch Office 12:",
    "Branch Office 13:",
    "Branch Office 14:",
    "Branch Office 15:",
    "Branch Office 16:",
    "viii)",
    "iii)",
    "vii)",
    "iv)",
    "vi)",
    "ii)",
    "i)",
    "v)",
    ";",
]
PERMANENT_ID_RE = re.compile(r"^(?P<name>.+?)（永久參考號：(?P<unsc_num>.+?)）$")


def apply_details_override(
    context: Context, entity: Entity, lookup_result: datapatch.Result
) -> None:
    details = lookup_result.details[0]

    entity.add("name", details.get("name"))
    entity.add_cast("Person", "birthDate", details.get("dob"))
    entity.add_cast("Person", "birthPlace", details.get("pob"))
    entity.add("notes", details.get("notes"))
    entity.add("idNumber", details.get("id_num"))
    entity.add("address", details.get("address"))
    entity.add("email", details.get("email"))
    entity.add("phone", details.get("telephone"))


def parse_names(
    context: Context, item_num: str, entity: Entity, names_raw: str, aliases_raw: str
) -> None:
    # Deal with UNSC numbers in names
    perm_id_match = PERMANENT_ID_RE.match(names_raw.strip())
    if perm_id_match:
        raw_name_without_unsc_id = perm_id_match.group("name").strip()
        unsc_num = perm_id_match.group("unsc_num")
        if unsc_num is not None and len(unsc_num) > 3:
            sanction = h.make_sanction(context, entity)
            sanction.add("unscId", unsc_num)
            context.emit(sanction)
    else:
        raw_name_without_unsc_id = names_raw.strip()

    if "永久參考號" in raw_name_without_unsc_id:
        context.log.warning(
            "Failed to separate name and UNSC number", names_raw=names_raw
        )

    original_names = Names(name=raw_name_without_unsc_id, alias=aliases_raw.strip())
    h.apply_reviewed_names(context, entity, original=original_names)


def crawl_row(context: Context, row: dict[str, str]) -> None:
    # Running number, too unstable to build and ID from.
    item_num = row.pop("項次item", None)
    assert item_num is not None, "Missing item number"
    names_str = row.pop("名稱name").strip()
    aliases_str = row.pop("別名alias").strip()
    if len(names_str) == 0 and len(aliases_str) == 0:
        return

    entity = context.make("LegalEntity")
    entity.id = context.make_id(names_str, aliases_str)

    parse_names(context, item_num, entity, names_str, aliases_str)

    for address in h.multi_split(row.pop("地址address"), ADDRESS_SPLITS):
        if len(address) == 2:
            entity.add("country", address)
            continue
        # Generic override to map more details in the address field
        details_lookup_result = context.lookup("details", address)
        if details_lookup_result is not None:
            apply_details_override(context, entity, details_lookup_result)
        else:
            entity.add("address", address)

    for id_number in row.pop("護照號碼ID Number").split(";"):
        # Generic override to map more details in the ID number field
        details_lookup_result = context.lookup("details", id_number)
        if details_lookup_result is not None:
            apply_details_override(context, entity, details_lookup_result)
        else:
            entity.add("idNumber", id_number)

    for country in row.pop("國家代碼country code").split(";"):
        entity.add("country", country)
    entity.add("topics", "export.control")

    context.emit(entity)
    context.audit_data(row)


def check_table_request(context: Context, doc: etree._Element) -> None:
    """Warn if the page might no longer request TABLE_URL to fill its document table."""
    script = h.xpath_element(
        doc, ".//script[contains(text(), 'getDataByNodeidEn.ashx')]"
    )
    if not h.assert_dom_hash(script, TABLE_SCRIPT_HASH):
        context.log.warning(
            "The script loading the document table changed: check that TABLE_URL is "
            "still the request it makes on page load, then accept the new hash."
        )
    for input_id, expected in TABLE_PAGE_STATE.items():
        value = h.xpath_element(doc, f".//input[@id='{input_id}']").get("value") or ""
        if value != expected:
            context.log.warning(
                "Page state used to build the document table request changed: "
                "check that TABLE_URL is still the request the page makes on load.",
                input_id=input_id,
                expected=expected,
                value=value,
            )


def crawl(context: Context) -> None:
    # On the dataset page is a link to a PDF file that contains a link to the CSV file.
    # Assert on the content of the PDF file in the hope that it changes when the list is
    # updated.
    source_url = context.dataset.model.url
    assert source_url is not None, "Dataset model URL is not set"
    session_id = str(uuid4())
    page = zyte_api.fetch(
        context,
        zyte_api.ZyteAPIRequest(
            url=source_url, geolocation=GEOLOCATION, session_id=session_id
        ),
    )
    assert page.status_code == 200, page.status_code
    doc = html.fromstring(page.response_text)
    check_table_request(context, doc)

    table_result = zyte_api.fetch(
        context,
        zyte_api.ZyteAPIRequest(
            url=TABLE_URL,
            geolocation=GEOLOCATION,
            headers={"X-Requested-With": "XMLHttpRequest", "Referer": source_url},
            session_id=session_id,
        ),
    )
    assert table_result.status_code == 200, table_result.status_code
    table_data = json.loads(table_result.response_text)
    if table_data["Html"] is None:
        raise ValueError(
            "The document table endpoint returned no documents. It does so for "
            "requests without the session cookie set by the dataset page; check "
            "whether the table shows on the dataset page in a browser from Taiwan."
        )
    # The page shows 10 documents per page; more would push some to later pages.
    if table_data["Count"] > 10:
        context.log.warning(
            "More documents than fit on the first page of the document table: "
            "check whether the SHTC Entity List is still on the first page.",
            count=table_data["Count"],
        )
    table = html.fromstring(table_data["Html"])

    url_xpath = ".//a[@title='SHTC Entity List']/@href"
    urls = h.xpath_strings(table, url_xpath)
    assert len(urls) == 1, 'Expected exactly one document called "SHTC Entity List"'
    _, _, _, links_pdf = zyte_api.fetch_resource(
        context, "shtc_links.pdf", urls[0], OCTET_STREAM, geolocation=GEOLOCATION
    )
    if not h.assert_file_hash(links_pdf, "d046359c5be70faccb040a94035bba54faff6e80"):
        context.log.warning(
            "SHTC Entity List document changed: check whether the CSV download link "
            "it contains still matches data.url in tw_shtc.yml, update the URL if it "
            "doesn't, then accept the new hash.",
            url=urls[0],
        )

    # Crawl the CSV file
    _, _, _, path = zyte_api.fetch_resource(
        context, "shtc_list.csv", context.data_url, CSV, geolocation=GEOLOCATION
    )
    context.export_resource(path, mime_type=CSV, title=context.SOURCE_TITLE)
    # utf-8-sig filters out weird Microsoft BOM artifacts
    with open(path, encoding="utf-8-sig") as infh:
        for row in csv.DictReader(infh):
            crawl_row(context, row)

    assert_all_accepted(context, raise_on_unaccepted=False)
