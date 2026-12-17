import re
from csv import DictReader

from rigour.mime.types import CSV

from zavod import Context
from zavod import helpers as h
from zavod.entity import Entity
from zavod.extract import zyte_api
from zavod.stateful.review import assert_all_accepted


def apply_identifier(context: Context, entity: Entity, id_number_line: str) -> None:
    # Belgian national register numbers come without a type: "NRN 87.02.28-365.54"
    if "(" not in id_number_line:
        entity.add("idNumber", id_number_line)
        return

    # A number followed by its "(code-Label)" type, sometimes with more text:
    #   "R00012098 (passport-National passport)"
    #   "02810614 (id-National identification card) (ID no)"
    #   "0363464 (passport-National passport)  (issued by Palestinian Authority)"
    #   "1156171000370 (regnumber-Registration Number)  (on 2015-04-28)(BIN/OGRN)"
    #   "00868774 (passport-National passport)  (valid to 2014-04-27)[known to be expired]"
    #   "4032815 (imo-IMO (vessel identification))"
    # Values that do not fit stay in notes, e.g.:
    #   "12/YAKANA(N)006981 (passport-National passport)"
    #   "N°235/MISPAT/DIRCAB/DGPC/DGAEI/SI/SP (passport-National passport)  (issued by …)"
    match = re.match(r"([\w /-]{5,25}?)\s+\((\w+)-", id_number_line)
    if match is None:
        entity.add("notes", id_number_line)
        return
    number, code = match.groups()
    prop = context.lookup_value("identifier_prop", code, warn_unmatched=True)
    if prop is None or prop not in entity.schema.properties:
        entity.add("notes", id_number_line)
        return

    entity.add(prop, number, original_value=id_number_line)
    # Keep any issue date, issuer or remark that follows the type.
    if id_number_line.count("(") > 1:
        entity.add("notes", id_number_line)


def crawl_row(
    context: Context, entity_id: str | None, row: dict[str, list[str]]
) -> None:
    schema = context.lookup_value(
        "subject_type",
        row.pop("type")[0],
        default="LegalEntity",
        warn_unmatched=True,
    )
    schema = context.lookup_value("schema_override", entity_id, default=schema)
    assert schema is not None
    entity = context.make(schema)
    entity.id = entity_id

    whole_names = row.pop("Wholename")
    assert whole_names, row
    original = h.Names()
    for whole_name in whole_names:
        original.add("name", whole_name)
    h.apply_reviewed_names(context, entity, original=original)

    for id_number_line in row.pop("Number"):
        apply_identifier(context, entity, id_number_line)
    entity.add("notes", row.pop("Remark"))
    entity.add("sourceUrl", row.pop("Links"))
    entity.add("topics", "sanction")

    if entity.schema.is_a("Person"):
        entity.add("lastName", row.pop("Lastname"))
        entity.add("firstName", row.pop("Firstname"))
        entity.add("middleName", row.pop("Middlename"))
        entity.add("gender", row.pop("Gender"))
        entity.add("birthPlace", row.pop("Birth place"))
        entity.add("country", row.pop("Birth country"))
        h.apply_dates(
            entity,
            "birthDate",
            row.pop("Birth date"),
            # The list holds birth dates from 1925, before the default 100-year
            # window. A sanctioned person is old enough to have acted, so their
            # birth date can be another 15 years back.
            two_digit_year_base=h.TWO_DIGIT_BIRTH_YEAR_BASE - 15,
        )
        entity.add("position", row.pop("Function"))
    else:
        # There's an organization with the following Firstname
        # "صنایع شهید ستاری"
        entity.add("name", row.pop("Firstname"))
        entity.add("notes", row.pop("Function"))
        row.pop("Gender")  # Rustecdrone is male, apparently.

    sanction = h.make_sanction(context, entity)
    for listing_date in row.pop("Publication date"):
        h.apply_date(
            sanction,
            "listingDate",
            listing_date,
            # The oldest measures implement UN Security Council Resolution 1267 (1999).
            two_digit_year_base=1990,
        )
    for embargo in row.pop("Embargos"):
        program_id = h.lookup_sanction_program_key(context, embargo)
        sanction.add("programId", program_id)
    sanction.add("reason", row.pop("Regulation"))

    context.emit(entity)
    context.emit(sanction)

    context.audit_data(row)


def crawl(context: Context) -> None:
    _, _, _, path = zyte_api.fetch_resource(
        context, "source.csv", context.data_url, geolocation="BE"
    )
    context.export_resource(path, CSV, title=context.SOURCE_TITLE)
    with open(path, encoding="utf-8-sig") as fh:
        reader = DictReader(fh, delimiter=";")
        for row in reader:
            # Use raw values before any splitting/replacing for entity id
            name = row.get("Wholename")
            birth_date = row.get("Birth date")
            birth_country = row.get("Birth country")
            entity_id = context.make_id(name, birth_date, birth_country)
            # They split distinct values with newlines. They also have some
            # literal backslash-n sequences which are some kind of data handling mistake
            # and not delimiting distinct values.
            row = {k: v.replace("\\n", " ") for k, v in row.items()}
            split_row = {k: h.multi_split(v, ["\n"]) for k, v in row.items()}
            crawl_row(context, entity_id, split_row)

    assert_all_accepted(context, raise_on_unaccepted=False)
