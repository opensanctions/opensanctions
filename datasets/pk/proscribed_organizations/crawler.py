import re

from normality import squash_spaces

from zavod import Context, Entity
from zavod import helpers as h
from zavod.extract.zyte_api import fetch_html
from zavod.stateful.review import assert_all_accepted
from zavod.util import Element


def make_organization(context: Context, name: str) -> Entity:
    entity = context.make("Organization")
    entity.id = context.make_id(name)
    h.apply_reviewed_names(context, entity, original=h.Names(name=name))
    return entity


def crawl_affiliate(
    context: Context,
    parent: Entity,
    name: str,
    program_name: str,
    program_key: str | None,
) -> None:
    entity = make_organization(context, name)

    # The page doesn't date the affiliates' own listing, so the date they were
    # first seen is recorded instead.
    sanction = h.make_sanction(
        context,
        entity,
        key=program_name,
        program_name=program_name,
        program_key=program_key,
    )
    checksum = h.record_hash({"name": name, "parent": parent.id})
    h.finalize_sanction(context, sanction, key=entity.id, checksum=checksum)
    entity.add("topics", ["sanction", "crime.terror"])
    context.emit(sanction)
    context.emit(entity)

    link = context.make("UnknownLink")
    link.id = context.make_id(entity.id, "affiliated", parent.id)
    link.add("subject", entity)
    link.add("object", parent)
    link.add("role", "Affiliated organization")
    context.emit(link)


def crawl_row(
    context: Context,
    row: dict[str, Element],
    program_name: str,
    program_key: str | None,
    measure: str,
) -> None:
    serial = h.element_text(row.pop("#"))
    assert serial.isdigit(), serial
    name_cell = row.pop("NAME")
    listing_date = h.element_text(row.pop("NOTIFICATION DATE"))
    assert len(row) == 0, row.keys()

    # Affiliates are nested in the name cell as a list, after the name itself.
    name = squash_spaces(" ".join(h.xpath_strings(name_cell, "./text()")))
    assert len(name) > 0, h.element_text(name_cell)
    for child in name_cell:
        assert child.tag == "ol", (child.tag, name)
    affiliates = [h.element_text(li) for li in h.xpath_elements(name_cell, "./ol/li")]

    entity = make_organization(context, name)
    if measure == "sanction":
        sanction = h.make_sanction(
            context,
            entity,
            key=program_name,
            program_name=program_name,
            program_key=program_key,
        )
        h.apply_date(sanction, "listingDate", listing_date)
        # Proscription takes effect with the notification.
        h.finalize_sanction(context, sanction, effective_on_listing=True)
        # Both the ATA and UN 1267 lists designate for involvement in terrorism.
        entity.add("topics", ["sanction", "crime.terror"])
        context.emit(sanction)
    elif measure == "risk":
        assert len(affiliates) == 0, name
        risk = h.make_risk(
            context,
            entity,
            key=program_name,
            program_name=program_name,
            program_key=program_key,
        )
        h.apply_date(risk, "listingDate", listing_date)
        context.emit(risk)
    else:
        raise ValueError(f"Unknown measure: {measure!r}")
    context.emit(entity)

    for affiliate in affiliates:
        crawl_affiliate(context, entity, affiliate, program_name, program_key)


def crawl(context: Context) -> None:
    rows_xpath = "//div[@class='card']//tbody/tr"
    actions = [
        {
            "action": "waitForSelector",
            "selector": {"type": "xpath", "value": rows_xpath},
            "timeout": 15,
        },
    ]
    doc = fetch_html(context, context.data_url, rows_xpath, actions, cache_days=1)

    for card in h.xpath_elements(doc, "//div[@class='card']"):
        header = h.element_text(
            h.xpath_element(card, "./div[contains(@class, 'card-header')]")
        )
        match = re.fullmatch(r"(\d+) - (.+)", header)
        assert match is not None, header
        count, title = int(match.group(1)), match.group(2)

        res = context.lookup("section", title, warn_unmatched=True)
        if res is None:
            continue

        table = h.xpath_element(card, ".//table")
        rows = list(h.parse_html_table(table, slugify_headers=False))
        assert len(rows) == count, (title, count, len(rows))
        for row in rows:
            crawl_row(context, row, title, res.program_key, res.measure)

    assert_all_accepted(context, raise_on_unaccepted=False)
