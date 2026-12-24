import re

from zavod import Context, Entity
from zavod import helpers as h
from zavod.extract import zyte_api
from zavod.stateful.positions import PositionCategorisation, categorise

# The biography has a sentence like "Родился 28 января 1965 года в городе Минске."
BORN_DATE = re.compile(
    r"^Родил(?:ся|ась)\b[^\n]*?\b(\d{1,2} \w+ \d{4})\b", re.MULTILINE
)


def crawl_member(
    context: Context,
    source_url: str,
    position: Entity,
    categorisation: PositionCategorisation,
) -> None:
    name_xpath = ".//h1/text()"
    detail_page = zyte_api.fetch_html(
        context,
        source_url,
        unblock_validator=name_xpath,
        html_source="httpResponseBody",
        geolocation="BY",
        cache_days=1,
    )
    name = h.xpath_string(detail_page, name_xpath).strip()

    person = context.make("Person")
    person.id = context.make_id(name, source_url)
    person.add("name", name, lang="rus")
    person.add("sourceUrl", source_url)
    # Members of the Council of the Republic must be citizens of Belarus (Constitution
    # of the Republic of Belarus, Article 92).
    # https://www.constituteproject.org/constitution/Belarus_2004
    person.add("citizenship", "by")

    paragraphs = [
        text
        for p in h.xpath_elements(detail_page, '//div[@id="biography_info"]//p')
        if (text := h.element_text(p))
    ]
    if len(paragraphs) != 0:
        biography = "\n".join(paragraphs)
        person.add("notes", biography, lang="rus")

        matches = BORN_DATE.findall(biography)
        if len(matches) == 1:
            h.apply_date(person, "birthDate", matches[0])

    occupancy = h.make_occupancy(
        context, person, position, categorisation=categorisation
    )
    if occupancy is None:
        return
    context.emit(occupancy)
    context.emit(person)


def crawl(context: Context) -> None:
    position = h.make_position(
        context,
        name="Member of the Council of the Republic of Belarus",
        country="by",
        topics=["gov.national", "gov.legislative"],
        wikidata_id="Q15623433",
        lang="eng",
    )
    categorisation = categorise(context, position)
    if not categorisation.is_pep:
        return
    context.emit(position)

    # sovrep.gov.by times out connections from outside Belarus, so go via Zyte.
    xpath = '//a[@class="senator_item_title"]/@href'
    doc = zyte_api.fetch_html(
        context,
        context.data_url,
        unblock_validator=xpath,
        html_source="httpResponseBody",
        geolocation="BY",
        cache_days=1,
        absolute_links=True,
    )
    for member_link in h.xpath_strings(doc, xpath):
        crawl_member(context, member_link, position, categorisation)
