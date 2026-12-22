from rigour.mime.types import XLSX
from python_calamine import CalamineWorkbook
import re

from zavod import Context, helpers as h
from zavod.extract import zyte_api

# Regular expression to match the comma before "Inc."
INC_PATTERN = r",\s*Inc\."


def crawl_item(row: dict[str, str | None], context: Context) -> None:
    if not row.get("name"):
        return

    names_raw = row.pop("name")
    assert names_raw is not None, "Name field is required"
    names = names_raw.split("/")
    npi = row.pop("npi")
    kmap = row.pop("kmap_provider")
    dba = row.pop("d_b_a_business_name")
    if dba is not None:
        dba = re.sub(INC_PATTERN, " Inc.", dba)
    termination_date = row.pop("termination_date")
    comments = row.pop("comments")
    entity = context.make("LegalEntity")
    # TODO: Re-key based on raw_names, for now we ignore the type error
    # to avoid the re-key.
    # TODO: The NPI was meant to be part of this ID, but it was always None
    # here because it is popped above. Including it would re-key every entity:
    # is now the right time for the re-key?
    entity.id = context.make_id(names)  # type: ignore

    entity.add("name", names)
    entity.add("alias", h.multi_split(dba, [" / ", ", "]))
    entity.add("country", "us")
    entity.add("npiCode", h.multi_split(npi, [";", "\n"]))
    entity.add("topics", "debarment")
    entity.add("sector", row.pop("provider_type"))
    if kmap is not None and kmap != "N/A":
        entity.add("description", "KMAP Provider Number " + kmap)

    sanction = h.make_sanction(context, entity)
    sanction.add("startDate", termination_date)
    sanction.add("summary", comments)

    context.emit(entity)
    context.emit(sanction)

    context.audit_data(row)


def crawl_excel_url(context: Context) -> str:
    file_xpath = "//*[text()='Termination List (XLSX)']"
    doc = zyte_api.fetch_html(
        context, context.data_url, unblock_validator=file_xpath, absolute_links=True
    )
    url = h.xpath_string(doc, file_xpath + "/@href")
    assert url is not None, "Could not find Excel file URL"
    return url


def crawl(context: Context) -> None:
    # First we find the link to the excel file
    excel_url = crawl_excel_url(context)
    _, _, _, path = zyte_api.fetch_resource(
        context, "source.xlsx", excel_url, expected_media_type=XLSX
    )
    context.export_resource(path, XLSX, title=context.SOURCE_TITLE)

    workbook = CalamineWorkbook.from_path(path)
    assert len(workbook.sheet_names) == 1, workbook.sheet_names

    for item in h.parse_xlsx_sheet(context, workbook.get_sheet_by_index(0), skiprows=1):
        crawl_item(item, context)
