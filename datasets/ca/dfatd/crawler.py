import shutil
from collections.abc import Iterator
from pathlib import Path

from normality import squash_spaces
from python_calamine import CalamineWorkbook
from rigour.ids import IMO
from rigour.mime.types import XLSX, XML
from followthemoney.types import registry

from zavod import Context
from zavod import helpers as h
from zavod.entity import Entity

# Spreadsheet column headings (English part) and the XML tags they correspond to.
XLSX_COLUMNS = [
    ("Regulation", "Country-Pays"),
    ("Entity or Ship", "EntityOrShip-EntiteOuNavire"),
    ("Title or Ship type", "TitleOrShipType-TitreOuTypeDeNavire"),
    ("Last Name", "LastName-NomDeFamille"),
    ("Given Names", "GivenName-Prenom"),
    ("Aliases", "Aliases-Alias"),
    ("Ship IMO number", "ShipIMONumber-NumeroOMIDuNavire"),
    (
        "Date of Birth or Ship build date",
        "DateOfBirthOrShipBuildDate-DateDeNaissanceOuDateDeConstructionDuNavire",
    ),
    ("Schedule", "Schedule-Annexe"),
    ("Item Number", "Item-NumeroDarticle"),
    ("Date of Listing", "DateOfListing-DateDinscription"),
]

NAME_SPLITS = [
    " (a.k.a.",
    " (also known as",
    "/",
]
ALIAS_SPLITS = [
    ",",
    ";",
    " (a.k.a.",
    " (also known as",
    "; a.k.a.",
    "ALIAS:",
    "Hebrew:",
    "Hebrew :",
    "Arabic:",
    "Arabic :",
    "Belarusian:",
    "Belarussian:",
    "Belarussian :",
    "Russian:",
    "Russian :",
    "Cyrillic:",
    "Ukrainian:",
    "Ukrainian :",
]


def split_name(name: str) -> list[str]:
    name = squash_spaces(name)
    parts: list[str] = []
    for part in h.multi_split(name, NAME_SPLITS):
        part = part.rstrip(";")
        # Splitting on " (also known as" leaves the closing ")" of the alias
        # behind. A balanced ")" belongs to the name, e.g. an acronym such as
        # "Marine Industries Organization (MIO)", so only strip unmatched ones.
        while part.endswith(")") and part.count(")") > part.count("("):
            part = part[:-1]
        if len(part):
            parts.append(part)
    return parts


def parse_imo_number(context: Context, value: str | None) -> str | None:
    """Return the IMO number of a record, if the ship column really holds one.

    The presence of an IMO number is what makes a record a ship, so a value that
    is not an IMO number must not reach the vessel branch. The source
    occasionally spills another column into this one; known cases are resolved
    in the `imo_number` lookup, anything else is surfaced as a warning.
    """
    if value is None or IMO.is_valid(value):
        return value
    res = context.lookup("imo_number", value, warn_unmatched=True)
    if res is None:
        return None
    return res.value


def apply_bilingual(context: Context, entity: Entity, prop: str, value: str) -> None:
    # Most values hold the English and the French text in one field, split by
    # "|", e.g. "Oil Tanker | Pétrolier" or "Major General | major-général".
    # Some values hold only one text, e.g. "Brigadier" or "Dr.".
    parts = value.split("|")
    if len(parts) == 1:
        entity.add(prop, squash_spaces(value))
    elif len(parts) == 2:
        english, french = parts
        entity.add(prop, squash_spaces(english), lang="eng", original_value=value)
        entity.add(prop, squash_spaces(french), lang="fra", original_value=value)
    else:
        context.log.warning("Unexpected bilingual value format", prop=prop, value=value)
        entity.add(prop, value)


def xml_rows(context: Context, path: Path) -> Iterator[dict[str, str]]:
    doc = context.parse_resource_xml(path)
    for node in doc.findall(".//record"):
        row: dict[str, str] = {}
        for child in node:
            if child.text is not None:
                text = child.text.strip()
                if text:
                    row[child.tag] = text
        yield row


def xlsx_rows(context: Context, path: Path) -> Iterator[dict[str, str]]:
    """Read the spreadsheet the publisher has served at the XML URL since
    2026-12-10, keyed and formatted like the XML records so that entity IDs
    stay the same."""
    sheet = CalamineWorkbook.from_path(path).get_sheet_by_name("Sheet1")
    headings = sheet.to_python(nrows=1)[0]
    assert len(headings) == len(XLSX_COLUMNS), headings
    for heading, (prefix, _) in zip(headings, XLSX_COLUMNS):
        assert str(heading).startswith(prefix), (heading, prefix)
    tags = [tag for _, tag in XLSX_COLUMNS]
    for record in h.parse_xlsx_sheet(context, sheet, skiprows=1, headers=tags):
        row: dict[str, str] = {}
        for tag, value in record.items():
            if value is None:
                continue
            # The XML has "\n" where a cell has a line break, and the entity
            # name goes into the entity ID as it is.
            text = value.replace("\r\n", "\n").replace("\r", "\n").strip()
            if text:
                row[tag] = text
        yield row


def crawl(context: Context) -> None:
    path = context.fetch_resource("source.xml", context.data_url)
    # check format by reading the first two bytes of the file
    with open(path, "rb") as fh:
        magic = fh.read(2)
    if magic == b"PK":
        xlsx_path = context.get_resource_path("source.xlsx")
        shutil.copyfile(path, xlsx_path)
        context.export_resource(xlsx_path, XLSX, title=context.SOURCE_TITLE)
        rows = xlsx_rows(context, xlsx_path)
    else:
        context.export_resource(path, XML, title=context.SOURCE_TITLE)
        rows = xml_rows(context, path)
    for row in rows:
        parse_entry(context, row)
    # Unaccepted reviews are not checked while the review mechanics for this
    # dataset are still being worked out:
    # https://github.com/opensanctions/opensanctions/issues/5825
    # assert_all_accepted(context, raise_on_unaccepted=False)


def parse_entry(context: Context, row: dict[str, str]) -> None:
    # The listing date was filled in for every record at once, and dates the
    # listing rather than an amendment.
    checksum = h.record_hash(
        {k: v for k, v in row.items() if k != "DateOfListing-DateDinscription"}
    )
    key = "|".join(
        (
            row.get("Country-Pays", ""),
            row.get("Schedule-Annexe", ""),
            row["Item-NumeroDarticle"],
        )
    )

    entity_name = row.pop("EntityOrShip-EntiteOuNavire", None)
    given_name = row.pop("GivenName-Prenom", None)
    last_name = row.pop("LastName-NomDeFamille", None)
    dob = row.pop(
        "DateOfBirthOrShipBuildDate-DateDeNaissanceOuDateDeConstructionDuNavire", None
    )
    dob_original = dob
    if dob is not None:
        excel_date = h.convert_excel_date(dob)
        if excel_date is not None:
            dob = excel_date
    title = row.pop("TitleOrShipType-TitreOuTypeDeNavire", None)
    imo_number = parse_imo_number(
        context, row.pop("ShipIMONumber-NumeroOMIDuNavire", None)
    )
    schedule = row.pop("Schedule-Annexe", None)
    if schedule in ("N/A", None):
        schedule = ""
    if entity_name is None:
        entity_name = h.make_name(given_name=given_name, last_name=last_name)
    program = row.pop("Country-Pays")
    country = program
    if program is not None and "/" in program:
        country, _ = program.split("/", 1)

    original = h.Names()
    suggested = h.Names()
    entity = context.make("LegalEntity")
    country_code = registry.country.clean(country)
    entity.id = context.make_id(schedule, country_code, entity_name)
    if imo_number is not None:
        entity = context.make("Vessel")
        entity.id = context.make_id(schedule, country_code, entity_name, imo_number)
        entity.add("imoNumber", imo_number)
        if entity_name is not None:
            vessel_name = squash_spaces(entity_name)
            entity.add("name", vessel_name)
            original.add("name", vessel_name)
            suggested.add("name", vessel_name)
        if title is not None:
            apply_bilingual(context, entity, "type", title)
        h.apply_date(entity, "buildDate", dob, original_value=dob_original)
    elif given_name is not None or last_name is not None or dob is not None:
        entity.add_schema("Person")
        h.apply_name(entity, first_name=given_name, last_name=last_name)
        h.apply_date(
            entity,
            "birthDate",
            dob,
            original_value=dob_original,
            # The list holds birth dates from 1924, before the default 100-year
            # window. A sanctioned person is old enough to have acted, so their
            # birth date can be another 15 years back.
            two_digit_year_base=h.TWO_DIGIT_BIRTH_YEAR_BASE - 15,
        )
        if title is not None:
            apply_bilingual(context, entity, "title", title)
    elif entity_name is not None:
        original.add("name", entity_name)
        for name in split_name(entity_name):
            entity.add("name", name)
            suggested.add("name", name)
        h.apply_date(entity, "incorporationDate", dob, original_value=dob_original)
        assert dob is None, (dob, entity_name)

    entity.add("topics", "sanction")
    entity.add("country", country)
    program_key = h.lookup_sanction_program_key(context, program) if program else None
    sanction = h.make_sanction(
        context,
        entity,
        program_name=program,
        source_program_key=program,
        program_key=program_key,
    )
    sanction.add("program", program)
    sanction.add("reason", schedule)
    sanction.add("authorityId", row.pop("Item-NumeroDarticle"))
    h.apply_date(
        sanction, "listingDate", row.pop("DateOfListing-DateDinscription", None)
    )

    names = squash_spaces(row.pop("Aliases-Alias", ""))
    if names:
        original.add("alias", names)
    for name in h.multi_split(names, ALIAS_SPLITS):
        trim_name = squash_spaces(name)
        # if " or " in trim_name:
        #     print("ALIAS", trim_name)
        entity.add("alias", trim_name)
        suggested.add("alias", trim_name)

    # Person names are built from the separate name part columns, so only
    # their aliases go to review.
    is_irregular, suggested = h.check_names_regularity(entity, suggested)
    h.review_names(
        context,
        entity,
        original=original,
        suggested=suggested,
        is_irregular=is_irregular,
    )

    context.audit_data(row)
    # Amending regulations are made, registered and in force on the same day.
    h.finalize_sanction(
        context, sanction, effective_on_listing=True, key=key, checksum=checksum
    )
    context.emit(entity)
    context.emit(sanction)
