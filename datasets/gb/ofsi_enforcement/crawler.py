import re
from typing import Any

from lxml import html
from lxml.html import HtmlElement
from rigour.names import extract_org_types

from zavod import Context
from zavod import helpers as h
from zavod.entity import Entity


def parse_fields(table: HtmlElement) -> dict[str, str]:
    """Read the two-column table below an action heading into a dict."""
    fields: dict[str, str] = {}
    for row in h.xpath_elements(table, ".//tr"):
        key = h.element_text(h.xpath_element(row, "./th"))
        assert key not in fields, (key, fields)
        fields[key] = h.element_text(h.xpath_element(row, "./td"))
    if set(fields) != {"Date", "Sector", "Penalty", "Reason", "Regulations"}:
        raise ValueError(f"Unexpected table fields: {list(fields)}")
    return fields


def default_party(context: Context, heading: str) -> dict[str, Any] | None:
    """Split a heading such as `Deutsche Bank AG London Branch (DBLB)` into
    the name and its abbreviation. Returns None unless the name carries a legal
    form, because the source does not say whether a party is a company."""
    match = re.fullmatch(r"(?P<name>[^()]+?)\s*\((?P<abbr>[^()]+)\)", heading)
    if match is None:
        assert "(" not in heading and ")" not in heading, heading
        name, abbreviation = heading, None
    else:
        name, abbreviation = match.group("name"), match.group("abbr")
    clean_name = context.lookup_value("type.name", name, name)
    assert clean_name is not None, heading
    if len(extract_org_types(clean_name)) == 0:
        return None
    return {"name": name, "abbreviation": abbreviation, "id_key": heading}


def crawl_party(
    context: Context,
    fields: dict[str, str],
    notice_url: str,
    article: Entity,
    *,
    name: str,
    schema: str = "Company",
    id_key: str | None = None,
    abbreviation: str | None = None,
    alias: str | None = None,
    registration_number: str | None = None,
) -> None:
    entity = context.make(schema)
    entity.id = context.make_id(id_key or name)
    entity.add("name", name)
    entity.add("abbreviation", abbreviation)
    entity.add("alias", alias)
    entity.add("registrationNumber", registration_number)
    entity.add("sector", fields["Sector"])
    entity.add("topics", "reg.action")

    # Some parties have been subject to more than one action, so key on the date.
    sanction = h.make_sanction(context, entity, key=fields["Date"])
    h.apply_date(sanction, "date", fields["Date"])
    sanction.set("sourceUrl", notice_url)
    sanction.add("provisions", fields["Penalty"])
    sanction.add("reason", fields["Reason"])
    sanction.add("summary", fields["Regulations"])

    documentation = h.make_documentation(context, entity, article)

    context.emit(entity)
    context.emit(sanction)
    context.emit(documentation)


def crawl(context: Context) -> None:
    data = context.fetch_json(context.data_url, cache_days=1)
    doc = html.fromstring(data["details"]["body"])

    headings = h.xpath_elements(doc, ".//h3")
    assert len(headings) > 0, "No enforcement actions found"
    for heading in headings:
        link = h.xpath_element(heading, "./a")
        name = h.element_text(link)
        notice_url = link.get("href")
        assert notice_url is not None, name
        table = h.xpath_element(heading, "./following-sibling::*[1][self::table]")
        fields = parse_fields(table)
        if not h.within_max_age(context, fields["Date"]):
            continue

        res = context.lookup("parties", notice_url)
        if res is not None:
            parties = res.parties
        else:
            party = default_party(context, name)
            if party is None:
                context.log.warning(
                    "Party has no legal form, add it to the `parties` lookup",
                    name=name,
                    url=notice_url,
                )
                continue
            parties = [party]

        article = h.make_article(
            context, notice_url, title=name, published_at=fields["Date"]
        )
        context.emit(article)
        for party in parties:
            crawl_party(context, fields, notice_url, article, **party)
