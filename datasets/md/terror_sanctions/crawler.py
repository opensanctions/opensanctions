import re

from normality import squash_spaces
from python_calamine import CalamineWorkbook
from rigour.mime.types import XLSX

from zavod import Context
from zavod import helpers as h

# UN Security Council permanent reference numbers, e.g. QDi.436, TAe.010, KPe.075.
# The two-letter prefix identifies the sanctions committee, the "i"/"e" suffix
# distinguishes individuals from entities.
UNSC_ID_REGEX = re.compile(r"^[A-Z]{2}[ie]\.\d{3,}$")

SPLITS = [
    "si",
    ";",
    "sau",
    "a)",
    "b)",
    "c)",
    "d)",
    "Aproximativ ",
    "Intre",
    "între",
    "și",
    "la",
    "din pasaport fals",
    "presupusă:",
]


def clean_name(string: str) -> str:
    name = re.sub(r"^[\]\), ]+", "", string)
    name = re.sub(r"[\[\(\., ]+$", "", string)
    return name


def parse_names(string: str) -> tuple[str, list[str]]:
    parts = string.split("alias")
    name = clean_name(parts[0])
    aliases = parts[1:] if len(parts) > 1 else []
    aliases = [clean_name(alias) for alias in aliases]
    return name, aliases


def crawl_row(context: Context, row: dict[str, str | None]) -> None:
    name_cell = row.pop("persoana_fizica_entitate")
    alias_cell = row.pop("alias")
    dob = row.pop("data_de_nastere")
    assert name_cell is not None, row

    # The source contains a placeholder row with dummy values.
    if name_cell == "np" and alias_cell == "alias" and dob == "23.23.23":
        return

    # Entity IDs are derived from the name and birth date, so differences in
    # whitespace must not affect them.
    name, name_cell_aliases = parse_names(squash_spaces(name_cell))
    if dob is not None:
        dob = squash_spaces(dob)

    entity = context.make("LegalEntity")
    entity.id = context.make_id(name, dob)
    entity.add("name", name)
    entity.add("topics", "sanction")
    entity.add("alias", name_cell_aliases)
    entity.add("alias", h.multi_split(alias_cell, [";", ","]))
    for date in h.multi_split(dob, SPLITS):
        entity.add_schema("Person")
        h.apply_date(entity, "birthDate", date)

    sanction = h.make_sanction(context, entity)
    ref_num = row.pop("numar_de_referinta")
    if ref_num is not None:
        if UNSC_ID_REGEX.match(ref_num):
            sanction.add("unscId", ref_num)
        else:
            # Row numbers within the annexes, or resolution references for
            # the lists which don't use UNSC permanent reference numbers.
            sanction.add("authorityId", ref_num)
    sanction.add("program", row.pop("sanctiuni_teroriste"), lang="mol")
    sanction.add("program", row.pop("sanctiuni_de_proliferare"), lang="mol")

    context.emit(entity)
    context.emit(sanction)

    context.audit_data(row)


def crawl(context: Context) -> None:
    path = context.fetch_resource("source.xlsx", context.data_url)
    context.export_resource(path, XLSX, title=context.SOURCE_TITLE)
    workbook = CalamineWorkbook.from_path(path)
    assert len(workbook.sheet_names) == 1, workbook.sheet_names

    for row in h.parse_xlsx_sheet(context, workbook.get_sheet_by_index(0)):
        crawl_row(context, row)
