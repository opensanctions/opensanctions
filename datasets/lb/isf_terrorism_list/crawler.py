import re

import xlrd
from rigour.mime.types import XLS

from zavod import Context, Entity
from zavod import helpers as h
from zavod.stateful.review import assert_all_accepted

PROGRAM_KEY = "LB-UNSC1373"


def crawl_affiliation(context: Context, entity: Entity, value: str | None) -> None:
    if value is None:
        return
    res = context.lookup("organization", value, warn_unmatched=True)
    if res is None or res.value is None:
        return
    # The same ID as the group's own row on the list, so the two merge.
    org_id = context.make_id(res.value)
    if org_id == entity.id:
        # The listed group's own row names itself as its organisation.
        return
    if not entity.schema.is_a("Person"):
        context.log.warning(
            "Organisation affiliated to another group", entity=entity.id, org=value
        )
        return
    org = context.make("Organization")
    org.id = org_id
    org.add("name", res.value)
    context.emit(org)

    membership = context.make("Membership")
    membership.id = context.make_id(entity.id, "member", org.id)
    membership.add("member", entity)
    membership.add("organization", org)
    context.emit(membership)


def crawl_row(context: Context, row: dict[str, str | None]) -> None:
    serial = row.pop("m")
    name = row.pop("alasm_walshhrt")
    assert name is not None, row
    father = row.pop("asm_alab")
    mother = row.pop("asm_alam")
    dob = row.pop("tarykh_alwladt")

    group_type = row.pop("fyt_almdrj")
    if group_type is None and father is not None:
        # Rows added since 2022 leave the category empty.
        schema: str | None = "Person"
    else:
        schema_key = name if group_type is None else group_type
        schema = context.lookup_value("schema", schema_key, warn_unmatched=True)
    if schema is None:
        return

    entity = context.make(schema)
    entity.id = context.make_id(name, father, mother, dob)
    names = h.Names(name=name)
    title = row.pop("alsft")
    if title is not None:
        res = context.lookup("title", title, warn_unmatched=True)
        if res is not None:
            if res.prop == "alias":
                names.add("alias", res.value)
            else:
                entity.add(res.prop, res.value)
    aliases = row.pop("alalqab")
    if aliases is not None:
        names.add("alias", aliases)
    h.apply_reviewed_names(context, entity, original=names)

    if father is not None:
        entity.add("fatherName", father)
    if mother is not None:
        entity.add("motherName", mother)
    if dob is not None:
        h.apply_date(
            entity, "birthDate", dob, two_digit_year_base=h.TWO_DIGIT_BIRTH_YEAR_BASE
        )
    birth_place = row.pop("mhl_alwladt_albldt_walwtn")
    # Some rows give a civil registry entry ("سجل 234/ فنيدق عكار") instead of a
    # place of birth; like the ID card column, it has no FtM property.
    if birth_place is not None and re.search(r"\d", birth_place) is None:
        entity.add("birthPlace", birth_place)
    # Organisations leave the person-only columns empty.
    nationality = row.pop("aljnsyt")
    if nationality is not None:
        entity.add("nationality", nationality)
    passport = row.pop("tfasyl_jwaz_alsfr")
    if passport is not None:
        entity.add("passportNumber", passport)
    position = row.pop("almnsb")
    if position is not None:
        entity.add("position", position)
    entity.add("address", row.pop("mkan_alaqamt"))
    crawl_affiliation(context, entity, row.pop("altnzym"))

    listing_date = row.pop("tarykh_aladraj")
    # A person listed twice (e.g. محمد الصاطم) gets one Sanction per listing.
    sanction = h.make_sanction(
        context, entity, key=listing_date, program_key=PROGRAM_KEY
    )
    sanction.add("reason", row.pop("mlwmat_akhry_adafyt"))
    sanction.add("summary", row.pop("mlahzat"))
    h.apply_date(sanction, "listingDate", listing_date)
    h.finalize_sanction(context, sanction, effective_on_listing=True)

    # The "last modified" column holds only "_" placeholders.
    last_modified = row.pop("akhr_tdyl")
    if last_modified not in (None, "_"):
        context.log.warning("Unexpected last-modified value", value=last_modified)
    resolution = row.pop("qrar_mjls_alamn")
    if resolution not in (None, "2001/1373", "2001/1373 (لبنان)"):
        context.log.warning(
            "Unexpected UNSC resolution", serial=serial, value=resolution
        )

    entity.add("topics", ["sanction", "crime.terror"])
    context.emit(sanction)
    context.emit(entity)
    # The ID card column holds a Lebanese civil registry entry (register number and
    # town), which is shared by a family and has no FtM property.
    context.audit_data(row, ignore=["tfasyl_btaqt_alhwyt"])


def crawl(context: Context) -> None:
    doc = context.fetch_html(context.data_url, absolute_links=True)
    url = h.xpath_string(doc, ".//a[contains(@href, '.xls')]/@href")
    path = context.fetch_resource("source.xls", url)
    context.export_resource(path, XLS, title=context.SOURCE_TITLE)
    book = xlrd.open_workbook(path.as_posix())
    for sheet in book.sheets():
        if sheet.name != "Sheet1":
            assert sheet.nrows == 0, sheet.name
            continue
        for row in h.parse_xls_sheet(context, sheet, skiprows=2):
            crawl_row(context, row)
    assert_all_accepted(context, raise_on_unaccepted=False)
