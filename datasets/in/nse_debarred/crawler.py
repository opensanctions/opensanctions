import zipfile
from collections.abc import Iterator
from urllib.parse import urljoin

import xlrd
from python_calamine import CalamineWorkbook
from rigour.mime.types import XLS, XLSX

from zavod import Context
from zavod import helpers as h
from zavod.entity import Entity
from zavod.extract import zyte_api


def crawl_ownership(
    context: Context, owner: Entity, asset_name: str, is_debarred: bool = False
) -> Entity:
    # The source describes these as proprietorship concerns of the debarred
    # person. Company inherits from both Asset and LegalEntity, so it fits the
    # range of Ownership:asset (LegalEntity does not).
    asset = context.make("Company")
    asset.id = context.make_id(owner.id, asset_name)
    asset.add("name", asset_name)
    if is_debarred:
        asset.add("topics", "debarment")
    ownership = context.make("Ownership")
    ownership.id = context.make_id("own", owner.id, asset_name)
    ownership.add("owner", owner)
    ownership.add("asset", asset)
    context.emit(ownership)
    context.emit(asset)
    return asset


def crawl_item(context: Context, row: dict[str, str | None], source_url: str) -> None:
    name = row.pop("entity_individual_name")
    pan = row.pop("pan")
    if name is None:
        return

    entity = context.make("LegalEntity")
    entity.id = context.make_id(name, pan)

    debarreds = [entity]

    names = h.multi_split(name, ["Proprietor of", "Owner of"])
    if len(names) == 2:
        name = names[0]
        crawl_ownership(context, entity, names[1])

    names = h.multi_split(name, ["Proprietor", "Owner", "Prop."])
    if len(names) == 2 and names[0].strip():
        name = names[1]
        asset_name = names[0]
        asset_is_debarred = False
        if "and its" in asset_name:
            asset_name = asset_name.replace("and its", "")
            asset_is_debarred = True
        asset = crawl_ownership(
            context, entity, asset_name, is_debarred=asset_is_debarred
        )
        if asset_is_debarred:
            debarreds.append(asset)
    address = None
    names = h.multi_split(name, ["(Address :"])
    if len(names) == 2:
        name = names[0]
        address = names[1].replace(")", "").strip()
        address = address.split(", RTA Folio No:")[0].strip()

    # It's a target if it wasn't revoked
    period = row.pop("period")
    is_revoked = period and "revoked" in period.lower()
    topics = "reg.warn" if is_revoked else "debarment"

    entity.add("name", name)
    if address is not None:
        entity.add("address", address)
    entity.add("jurisdiction", "in")
    if pan and "not provided" not in pan.lower():
        entity.add("taxNumber", pan)
    entity.add("topics", topics)
    din_cin = row.pop("din_cin")
    if din_cin and "-" not in din_cin:
        entity.add("description", din_cin)
        entity.add("registrationNumber", din_cin.split(" "))

    nse_circular_no = row.pop("nse_circular_no_for_debarment")
    order_date = row.pop("order_date")
    assert order_date is not None, name
    order_particulars = row.pop("order_particulars")
    assert order_particulars is not None, name
    circular_url = row.pop("nse_circular_no_for_debarment_url", None)

    context.emit(entity)
    for debarred in debarreds:
        sanction = h.make_sanction(context, debarred, key=nse_circular_no)
        h.apply_date(sanction, "date", order_date)
        sanction.add("description", "Order Particulars: " + order_particulars)
        sanction.add("duration", period)
        sanction.add("sourceUrl", [source_url, circular_url])
        if is_revoked:
            h.apply_date(
                sanction,
                "endDate",
                period,
                # No debarment on the list predates 1990, and debarments can end
                # in the future.
                two_digit_year_base=1990,
            )

        context.emit(sanction)

    context.audit_data(
        row,
        ignore=[
            "date_of_nse_circular",
            "symbol",
            "date_of_nse_circular_for_revocation",
            "date_of_nse_circular_url",
            "nse_circular_no_for_revocation_url",
            "nse_circular_no_for_revocation",
        ],
    )


def load_rows(context: Context, url: str, name: str) -> Iterator[dict[str, str | None]]:
    _, _, _, path = zyte_api.fetch_resource(
        context, filename=f"{name}.temp", url=url, geolocation="in"
    )
    # The source serves XLSX content under an .xls URL, so detect the format from
    # the content. XLSX files are ZIP archives.
    if zipfile.is_zipfile(path):
        path = path.rename(path.with_suffix(".xlsx"))
        context.export_resource(path, XLSX, title=context.SOURCE_TITLE)
        workbook = CalamineWorkbook.from_path(path)
        # The sheet name differs between the files, e.g. "Sheet1" and "Working".
        assert len(workbook.sheet_names) == 1, workbook.sheet_names
        sheet = workbook.get_sheet_by_index(
            0, load_merged_cells=False, load_hyperlinks=True
        )
        return h.parse_xlsx_sheet(context, sheet, extract_links=True)

    path = path.rename(path.with_suffix(".xls"))
    context.export_resource(path, XLS, title=context.SOURCE_TITLE)
    return h.parse_xls_sheet(context, xlrd.open_workbook(str(path))["Sheet1"])


def crawl(context: Context) -> None:
    others_url = urljoin(context.data_url, "prs_ra_others.xls")
    for name, url in [("sebi", context.data_url), ("other", others_url)]:
        for row in load_rows(context, url, name):
            crawl_item(context, row, source_url=url)
