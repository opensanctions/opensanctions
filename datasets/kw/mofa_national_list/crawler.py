import re

from zavod import Context
from zavod import helpers as h
from zavod.entity import Entity
from zavod.extract import zyte_api
from zavod.stateful.review import assert_all_accepted

PROGRAM_KEY = "KW-UNSC1373"

# The dominant shape of the "additional data" cell: a civil ID or identity number,
# optionally followed by a passport number. Every other shape is listed in the
# `extra_data` lookup.
EXTRA_RE = re.compile(
    r"(?:الرقم المدني|رقم الهوية): (?P<id>\d+)"
    r"(?:، (?:جواز|رقم الجواز): (?P<passport>[A-Z]{0,2} ?\d+))?"
)


def clean(value: str | None) -> str | None:
    """Return a cell's text, treating the source's dash placeholder as empty."""
    if value is None or value.strip() in ("", "-"):
        return None
    return value.strip()


def apply_birth_date(context: Context, entity: Entity, text: str) -> None:
    """Cast the entity to a Person with the birth dates in a source cell.

    A cell holds one date, or several years joined by an Arabic comma, or a year
    range which the `type.date` lookup resolves. Anything else raises so that a new
    source format is noticed rather than dropped.
    """
    for part in h.multi_split(text, ["،"]):
        res = context.lookup("type.date", part)
        if res is not None:
            dates = res.values
        else:
            dates = h.extract_date(context.dataset, part, fallback_to_original=False)
        entity.add_cast("Person", "birthDate", dates, original_value=part)


def apply_extra(context: Context, entity: Entity, text: str) -> None:
    """Apply the "additional data" cell: identifiers in the common shape, or a lookup.

    A cell outside the common shape must be listed in the `extra_data` lookup;
    anything else raises so that a new source format is noticed rather than
    mis-filed. A passport number casts the entity to a Person.
    """
    match = EXTRA_RE.fullmatch(text)
    if match is not None:
        entity.add("idNumber", match.group("id"), original_value=text)
        if match.group("passport") is not None:
            entity.add_cast(
                "Person", "passportNumber", match.group("passport"), original_value=text
            )
        return
    res = context.lookup("extra_data", text)
    if res is None:
        raise ValueError(f"Unparsed additional data: {text!r}")
    for prop, value in res.props.items():
        entity.add_cast("Person", prop, value, original_value=text)


def apply_nationality(context: Context, entity: Entity, text: str) -> None:
    """Apply the nationality cell as a nationality, casting to Person, or as a country.

    The source writes "<demonym> الجنسية" for people and a bare country or location
    for entities; the `nationality` lookup states which property each cell fills.
    An unlisted cell raises.
    """
    res = context.lookup("nationality", text)
    if res is None:
        raise ValueError(f"Unlisted nationality: {text!r}")
    for prop, value in res.props.items():
        entity.add_cast("Person", prop, value, original_value=text)


def crawl_row(context: Context, row: dict[str, str | None]) -> None:
    checksum = h.record_hash([row[key] for key in sorted(row)])
    seq = row.pop("seq")
    name = row.pop("name")
    assert seq is not None and name is not None, row
    birth_date = clean(row.pop("birth_date"))
    nationality = clean(row.pop("nationality"))
    extra = clean(row.pop("extra"))
    context.audit_data(row)

    entity = context.make("LegalEntity")
    entity.id = context.make_id(seq, name)
    # Birth dates, passports and nationalities may cast the entity to a Person; the
    # name review rules depend on the schema, so names come after them.
    if birth_date is not None:
        apply_birth_date(context, entity, birth_date)
    if extra is not None:
        apply_extra(context, entity, extra)
    if nationality is not None:
        apply_nationality(context, entity, nationality)
    h.apply_reviewed_names(context, entity, original=h.Names(name=name))
    entity.add("topics", "sanction")

    sanction = h.make_sanction(context, entity, program_key=PROGRAM_KEY)
    # The source issues no record ID, so the observation key follows the entity
    # identity: row number and name.
    h.finalize_sanction(
        context, sanction, key=h.record_hash([seq, name]), checksum=checksum
    )

    context.emit(entity)
    context.emit(sanction)


def crawl(context: Context) -> None:
    doc = zyte_api.fetch_html(
        context,
        context.data_url,
        ".//table//th[contains(., 'الاسم الكامل')]",
        html_source="httpResponseBody",
    )
    table = h.xpath_element(doc, "//table")
    rows: list[dict[str, str | None]] = []
    for cells in h.parse_html_table(table, slugify_headers=False):
        row: dict[str, str | None] = {}
        for header, value in h.cells_to_str(cells).items():
            key = context.lookup_value("columns", header)
            assert key is not None, header
            row[key] = value
        rows.append(row)

    # The list is numbered contiguously from 1; anything else means the page
    # changed shape or was cut short.
    seqs = [int(row["seq"] or "") for row in rows]
    if seqs != list(range(1, len(seqs) + 1)):
        raise ValueError(f"Row numbers are not contiguous from 1: {seqs}")

    for row in rows:
        crawl_row(context, row)
    assert_all_accepted(context, raise_on_unaccepted=False)
