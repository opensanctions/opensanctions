from collections.abc import Iterator

from zavod import Context, Entity
from zavod import helpers as h
from zavod.extract import zyte_api


def crawl_person(context: Context, row: dict[str, str | None]) -> None:
    checksum = h.record_hash(row)
    entity = context.make("Person")

    source_id = row.pop("Id")
    assert source_id is not None, "Person without Id"
    entity.id = context.make_slug("person", source_id)
    patronymic = row.pop("Patronymic", None)
    h.apply_name(
        entity,
        given_name=row.pop("Name", None),
        patronymic=patronymic if patronymic != "-" else None,
        last_name=row.pop("Surname", None),
    )
    h.apply_date(entity, "birthDate", row.pop("DataBirth", None))
    entity.add("birthPlace", row.pop("PlaceBirth", None))
    entity.add("idNumber", row.pop("Pin", None))
    emit_target(
        context, entity, sanction_key=f"person-{source_id}", sanction_checksum=checksum
    )
    context.audit_data(row)


def crawl_legal(context: Context, row: dict[str, str | None]) -> None:
    checksum = h.record_hash(row)
    entity = context.make("LegalEntity")

    names = row.pop("Name")
    assert names is not None, "Legal entity without Name"
    source_id = row.pop("Id")
    assert source_id is not None, "Legal entity without Id"
    entity.id = context.make_slug("legal", source_id)
    entity.add("name", names.split(", "))
    emit_target(
        context, entity, sanction_key=f"legal-{source_id}", sanction_checksum=checksum
    )
    context.audit_data(row)


def emit_target(
    context: Context, entity: Entity, *, sanction_key: str, sanction_checksum: str
) -> None:
    sanction = h.make_sanction(context, entity)
    entity.add("topics", "sanction")
    # The source dates neither listings nor amendments, so observe both.
    h.finalize_sanction(context, sanction, key=sanction_key, checksum=sanction_checksum)
    context.emit(entity)
    context.emit(sanction)


def fetch_rows(
    context: Context, list_type: str, tag: str, filename: str, title: str
) -> Iterator[dict[str, str | None]]:
    url = f"https://fiu.gov.kg/api/v1/public/sanction-lists/{list_type}/report?fileType=XML"
    _, _, _, path = zyte_api.fetch_resource(
        context, filename=filename, url=url, expected_media_type="application/xml"
    )
    context.export_resource(path, mime_type="application/xml", title=title)
    for node in context.parse_resource_xml(path).getroot():
        assert node.tag == tag, node.tag
        yield {el.tag: el.text for el in node}


def crawl(context: Context) -> None:
    # Read both lists before observing any record. The first run sets the baseline
    # even if it fails, and entries it didn't reach would later look newly listed.
    persons = list(
        fetch_rows(
            context,
            list_type="PERSON_PHYSIC",
            tag="SanctionsListKGPhysicDto",
            filename="source-physical.xml",
            title="Source data (individuals)",
        )
    )
    legals = list(
        fetch_rows(
            context,
            list_type="PERSON_LEGAL",
            tag="SanctionsListKGLegalDto",
            filename="source-legal.xml",
            title="Source data (legal entities)",
        )
    )
    for row in persons:
        crawl_person(context, row)
    for row in legals:
        crawl_legal(context, row)
