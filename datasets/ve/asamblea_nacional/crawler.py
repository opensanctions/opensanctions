"""
Crawl the website of the National Assembly of Venezuela and output
PEP entities for its members.
"""

import re
from collections.abc import Iterator
from urllib.parse import parse_qs, urlparse

from lxml.html import HtmlElement

from zavod import Context, Entity
from zavod import helpers as h
from zavod.extract import zyte_api
from zavod.stateful.positions import categorise
from zavod.util import Element, ElementOrTree

BIRTHDATE = re.compile(r"fecha de nacimiento\s*:\s*(.*)$", re.IGNORECASE | re.MULTILINE)
BIRTHPLACE = re.compile(
    r"lugar de nacimiento\s*:\s*(.*)$", re.IGNORECASE | re.MULTILINE
)
IDENTITY = re.compile(r"(?:c\.i|cédula de identidad)\s*:\s*(\S+)", re.IGNORECASE)
WS = re.compile(r"\s+")
KNOWN_ERRORS = {"https://www.asambleanacional.gob.ve/diputado/vega-sosamaria-gabriela"}


def extract_marked_content(infobox: HtmlElement) -> str:
    """Do a slightly better extraction of content than what lxml
    offers, in the case where it was converted from a PDF in an
    attempt to preserve layout.
    """
    # Add newlines between markedContent spans
    mcs = infobox.iterfind(".//span[@class]")
    for el in mcs:
        classes = el.get("class")
        if classes is None:
            continue
        if "markedContent" not in classes.split():
            continue
        el.tail = "\n"
    return h.element_text(infobox, squash=False)


def crawl_infobox(context: Context, person: Entity, infobox: HtmlElement) -> None:
    """Do a best-effort extraction of some facts from the text of an
    infobox with a member's CV."""
    text = extract_marked_content(infobox)
    m = BIRTHDATE.search(text)
    if m:
        birthdate = m.group(1)
        birthdate = WS.sub(" ", birthdate)
        birthdate = birthdate.strip(" .;,")
        context.log.debug(f"Birthdate: '{birthdate}'")
        h.apply_date(person, "birthDate", birthdate)

    m = BIRTHPLACE.search(text)
    if m:
        birthplace = m.group(1)
        birthplace = WS.sub(" ", birthplace)
        birthplace = birthplace.strip(" .;,")
        context.log.debug(f"Place of birth: {birthplace}")
        person.add("birthPlace", birthplace)
    m = IDENTITY.search(text)
    if m:
        identity = m.group(1)
        identity = identity.strip(" .;,")
        context.log.debug(f"ID Number: {identity}")
        person.add("idNumber", identity)


def crawl_member_page(context: Context, person: Entity, name: str, href: str) -> None:
    """Attempt to extract information from a member's individual
    page."""
    context.log.debug(f"Fetching page for {name} from {href}")
    try:
        # Zyte bypasses a 403 on direct requests; Zyte exits outside VE are
        # intermittently refused (421 domain-unreachable).
        page = zyte_api.fetch_html(
            context, href, ".//h3", geolocation="VE", cache_days=1
        )
    except Exception as err:
        if href in KNOWN_ERRORS:
            context.log.info(f"Exception when fetching {href}: {err}")
            return
        raise
    # Try to find a CV (not always present)
    tabs = page.find(".//ul[@uk-tab]")
    if tabs is None:
        context.log.debug(f"No info tabs found for {name}")
        return
    # Find the index of the CV
    for cv_idx, el in enumerate(tabs.iterfind(".//a")):
        if el.text is None:
            context.log.error(f"No text in tab {cv_idx}")
            continue
        if el.text.strip().lower() == "curriculo":
            context.log.debug(f"CV found for {name} in tab {cv_idx}")
            break
    else:
        context.log.debug(f"No CV found for {name}")
        return
    # Now find the list of tabs and get the corresponding one
    for switcher in page.iterfind(".//ul[@class]"):
        classes = switcher.get("class")
        if classes is None:
            continue
        if "uk-switcher" in classes.split():
            break
    else:
        context.log.debug(f"No switcher found for {name}")
        return
    # Unfortunately... these are not formatted in any particular way.
    # Do a best-effort extraction of some facts from the plain text
    crawl_infobox(context, person, list(switcher)[cv_idx])


def crawl_member(
    context: Context, member_link: Element, party: str | None, state: str
) -> None:
    """Extract member information from individual page."""
    assert member_link.text is not None
    member_name = WS.sub(" ", member_link.text.strip())
    position = h.make_position(
        context,
        name="Member of the National Assembly of Venezuela",
        country="Venezuela",
        topics=["gov.national", "gov.legislative"],
        wikidata_id="Q20011182",
        lang="eng",
    )
    categorisation = categorise(context, position)
    if not categorisation.is_pep:
        context.log.debug(f"Member {member_name} is not PEP")
        return

    person = context.make("Person")
    person.id = context.make_id(member_name)
    # https://venezuela.justia.com/federales/constitucion-de-la-republica-bolivariana-de-venezuela/titulo-v/capitulo-i/
    person.add("citizenship", "ve")
    person.add("political", party)
    context.log.debug(f"Unique ID {person.id}")
    h.apply_name(person, full=member_name, lang="spa")

    member_href = member_link.get("href")
    if member_href is None:
        context.log.error(f"No link found for {member_name}")
    else:
        crawl_member_page(context, person, member_name, member_href)
    person.add("sourceUrl", member_href)

    occupancy = h.make_occupancy(
        context, person, position, categorisation=categorisation
    )
    if occupancy is not None:
        occupancy.add("constituency", state)
        context.emit(person)
        context.emit(position)
        context.emit(occupancy)


def crawl_members(context: Context, page: ElementOrTree) -> None:
    """Extract members from a page."""
    # Don't XPath, too much trouble (wish we had CSS selectors)
    for el in page.iterfind(".//div[@class]"):
        classes = el.get("class")
        if classes is None:
            continue
        if "text-diputado-slider" not in classes.split():
            continue
        member_link = el.find(".//a")

        party_el, state_el = h.xpath_elements(el, ".//small", expect_exactly=2)
        party_raw = h.element_text(party_el)
        state_raw = h.element_text(state_el)
        assert "Partido" in party_raw, f"Unexpected party format: {party_raw}"
        assert "Estado:" in state_raw, f"Unexpected state format: {state_raw}"
        state = state_raw.split("Estado: ")[1].strip()

        party_split = party_raw.split("Partido: ")
        # Some people are partyless (in this case, len(party_split) == 1)
        party: str | None = None
        if len(party_split) == 2:
            party = party_split[1].strip()
        elif len(party_split) != 1:
            raise ValueError(f"Unexpected party format: {party_raw}")

        if member_link is None:
            context.log.error(f"No page found in element {el}")
            continue
        crawl_member(context, member_link, party, state)


def crawl_member_list(context: Context) -> Iterator[ElementOrTree]:
    """Iterate through pages in member list from the website."""
    context.log.info(f"Fetching front page from {context.data_url}")
    page_number = 1
    page: HtmlElement = zyte_api.fetch_html(
        context, context.data_url, ".//h3", geolocation="VE", cache_days=1
    )
    yield page
    while True:
        next_links = page.find_rel_links("next")
        if not next_links:
            context.log.debug('No rel="next" link found, stopping')
            break
        # Make sure there's a link to the next page
        for link in next_links:
            href = link.get("href")
            if href is None:
                context.log.error('Missing href for rel="next" link')
                continue
            page_queries = parse_qs(urlparse(href).query).get("page")
            if page_queries is None or len(page_queries) == 0:
                context.log.error('Missing page for rel="next" link')
                continue
            next_page = int(page_queries[0])
            if next_page == page_number + 1:
                break
        else:
            raise ValueError(f"Link to page {page_number + 1} not found")
        page_number = next_page
        context.log.debug(f"Fetching page {page_number} from {href}")
        page = zyte_api.fetch_html(
            context, href, ".//h3", geolocation="VE", cache_days=1
        )
        yield page


def crawl(context: Context) -> None:
    """Retrieve web pages for the National Assembly and extract
    entities for members."""
    for page in crawl_member_list(context):
        crawl_members(context, page)
