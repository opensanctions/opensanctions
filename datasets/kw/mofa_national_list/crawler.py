import re

from zavod import Context
from zavod import helpers as h
from zavod.entity import Entity
from zavod.extract import zyte_api
from zavod.stateful.review import assert_all_accepted

PROGRAM_KEY = "KW-UNSC1373"

# Labels in the "additional data" cell and the property each one fills.
EXTRA_LABELS = {
    "الرقم المدني": "idNumber",
    "رقم الهوية": "idNumber",
    "رقم الجواز": "passportNumber",
    "جواز": "passportNumber",
    "رقم التسجيل": "registrationNumber",
}
# Longest label first, so "جواز" cannot match inside "رقم الجواز".
_LABEL = "|".join(sorted(EXTRA_LABELS, key=len, reverse=True))
# Civil IDs are bare digits; passports may carry a one or two letter prefix ("P7376803",
# "LR 2094369"). Several values under one label are joined by an Arabic comma.
_VALUE = r"[A-Z]{0,2} ?\d+"
_VALUES = rf"{_VALUE}(?:،\s*{_VALUE})*"
SEGMENT_RE = re.compile(rf"({_LABEL})\s*:\s*({_VALUES})")
EXTRA_RE = re.compile(rf"{SEGMENT_RE.pattern}(?:،\s*{SEGMENT_RE.pattern})*")
LOCATION_RE = re.compile(r"(الموقع|مقره)\s*:\s*([^:\d]+)")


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


def apply_nationality(context: Context, entity: Entity, text: str) -> None:
    """Apply the nationality cell, which holds a demonym or, for entities, a location."""
    loc = LOCATION_RE.fullmatch(text)
    if loc is None:
        entity.add("country", text)
        return
    label, place = loc.groups()
    if label == "مقره":
        entity.add("address", place, lang="ara")
    entity.add("country", place)


def apply_extra(context: Context, entity: Entity, text: str) -> None:
    """Apply the "additional data" cell: labelled identifiers or a bare place name.

    The cell must either match a lookup override, be a location label, fully match
    the identifier grammar, or carry neither a colon nor a digit (a place name).
    Any other shape raises. A passport number casts the entity to a Person.
    """
    res = context.lookup("extra_data", text)
    if res is not None:
        for prop, value in res.props.items():
            entity.add(prop, value)
        return
    loc = LOCATION_RE.fullmatch(text)
    if loc is not None:
        entity.add("address", loc.group(2), lang="ara")
        return
    if EXTRA_RE.fullmatch(text) is not None:
        for seg in SEGMENT_RE.finditer(text):
            prop = EXTRA_LABELS[seg.group(1)]
            entity.add_cast("Person", prop, h.multi_split(seg.group(2), ["،"]))
        return
    if ":" in text or re.search(r"\d", text) is not None:
        raise ValueError(f"Unparsed additional data: {text!r}")
    entity.add("address", text, lang="ara")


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
    # Birth dates and passports may cast the entity to a Person; the name review
    # rules depend on the schema, so names come after them.
    if birth_date is not None:
        apply_birth_date(context, entity, birth_date)
    if extra is not None:
        apply_extra(context, entity, extra)
    h.apply_reviewed_names(context, entity, original=h.Names(name=name), lang="ara")
    if nationality is not None:
        apply_nationality(context, entity, nationality)
    entity.add("topics", "sanction")

    sanction = h.make_sanction(context, entity, program_key=PROGRAM_KEY)
    h.finalize_sanction(context, sanction, key=name, checksum=checksum)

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
