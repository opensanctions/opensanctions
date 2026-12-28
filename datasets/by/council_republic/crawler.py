import re

from normality import squash_spaces

from zavod import Context, Entity
from zavod import helpers as h
from zavod.extract import zyte_api
from zavod.shed.trans import apply_translit_full_name
from zavod.stateful.positions import PositionCategorisation, categorise
from zavod.util import LangText

# The biography has a "Родился ..." / "Родилась ..." (born) sentence carrying the date
# of birth, e.g. "Родилась 25 сентября 1960 года в городе Полоцке". The space after
# "года" is sometimes missing, so the captured date ends at the year.
BORN_DATE = re.compile(r"^Родил(?:ся|ась)\s+(\d{1,2}\s+[а-я]+\s+\d{4})", re.MULTILINE)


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
    apply_translit_full_name(context, person, LangText(name, "rus"))
    person.add("sourceUrl", source_url)
    # Members of the Council of the Republic must be citizens of Belarus (Constitution
    # of the Republic of Belarus, Article 92).
    # https://www.constituteproject.org/constitution/Belarus_2004
    person.add("citizenship", "by")

    # Some biographies wrap their text in inline elements inside the paragraph, and some
    # have their opening sentence directly in the container, before the first paragraph.
    biography_el = h.xpath_element(detail_page, '//div[@id="biography_info"]')
    paragraphs = [
        squash_spaces(biography_el.text or ""),
        *(h.element_text(p) for p in h.xpath_elements(biography_el, ".//p")),
    ]
    paragraphs = [text for text in paragraphs if text]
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
    # The Russian and Belarusian lists have the sitting members. The English list is empty.
    # Each member's photo links to the same page as their name, so select only the latter.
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
