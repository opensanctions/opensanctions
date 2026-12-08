import re
from typing import Any
from urllib.parse import urljoin

from zavod.stateful.positions import PositionCategorisation, categorise
from zavod.util import Element

from zavod import Context, Entity
from zavod import helpers as h


def crawl_member(
    context: Context,
    position: Entity,
    categorisation: PositionCategorisation,
    member_id: str,
    link: Element,
    term: tuple[str, str | None],
    sitting: dict[str, Any] | None,
) -> None:
    # Members who left mid-term carry a note, e.g. "Hon. Simeon SEOULE (Lost seat)".
    match = re.fullmatch(r"(.+?)\s*\(([^)]+)\)", h.element_text(link))
    raw_name, note = match.groups() if match else (h.element_text(link), None)
    name = h.strip_name_titles(context, raw_name)
    assert name, member_id

    person = context.make("Person")
    person.id = context.make_slug(member_id)
    person.add("name", name, original_value=raw_name if name != raw_name else None)
    person.add("sourceUrl", urljoin(context.data_url, f"/members/{member_id}"))
    # Members must be citizens: Constitution of Vanuatu, Art. 17(2).
    # https://constituteproject.org/constitution/Vanuatu_1983
    person.add("citizenship", "vu")

    occupancy = h.make_occupancy(
        context,
        person,
        position,
        period_start=term[0],
        period_end=term[1],
        categorisation=categorisation,
    )
    if occupancy is None:
        return
    occupancy.add("description", note)

    # The API describes the sitting legislature only.
    if sitting is not None:
        assert sitting.pop("status") == "sitting", member_id
        h.apply_name(
            person,
            first_name=sitting.pop("firstName").strip(),
            last_name=sitting.pop("lastName").strip(),
        )
        person.add("political", sitting.pop("party"))
        occupancy.add("constituency", sitting.pop("constituency"))
        context.audit_data(
            sitting,
            ignore=[
                "id",
                # Home island, government/opposition side and portfolios (ministries,
                # committees) are not captured.
                "homeIsland",
                "side",
                "portfolio",
                "photoUrl",
                "statusDate",
            ],
        )

    context.emit(occupancy)
    context.emit(person)


def crawl(context: Context) -> None:
    position = h.make_position(
        context,
        name="Member of the Parliament of Vanuatu",
        country="vu",
        topics=["gov.national", "gov.legislative"],
        wikidata_id="Q21294920",
        lang="eng",
    )
    categorisation = categorise(context, position)
    if not categorisation.is_pep:
        return
    context.emit(position)

    members = context.fetch_json(urljoin(context.data_url, "/api/v1/members"))
    sitting = {str(member["id"]): member for member in members}

    doc = context.fetch_html(context.data_url)
    articles = h.xpath_elements(doc, ".//article[starts-with(@id, 'legislature-')]")
    assert len(articles) >= 14, len(articles)
    for article in articles:
        label = h.xpath_string(article, "./p/text()").strip()
        start, end = h.xpath_strings(article, ".//dd/text()")
        start, end = start.strip(), end.strip()
        # Only the sitting legislature is open-ended.
        assert (label == "Current") == (end == "Present"), (label, end)
        term = (start, None if end == "Present" else end)
        links: dict[str, Element] = {}
        for link in h.xpath_elements(article, ".//a[starts-with(@href, '/members/')]"):
            member_id = link.get("href", "").removeprefix("/members/")
            assert member_id.isdigit(), member_id
            links[member_id] = link
        assert links, label
        if label == "Current" and links.keys() != sitting.keys():
            context.log.warning(
                "Sitting legislature and API members differ",
                legislature_only=sorted(links.keys() - sitting.keys()),
                api_only=sorted(sitting.keys() - links.keys()),
            )
        for member_id, link in links.items():
            current = sitting.get(member_id) if label == "Current" else None
            crawl_member(
                context, position, categorisation, member_id, link, term, current
            )
