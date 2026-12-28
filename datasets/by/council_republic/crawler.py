import re

from lxml.etree import _Element as Element
from normality import squash_spaces

from zavod import Context, Entity
from zavod import helpers as h
from zavod.extract import zyte_api
from zavod.shed.trans import apply_translit_full_name
from zavod.stateful.positions import PositionCategorisation, categorise
from zavod.util import LangText

# The Russian and Belarusian lists have the sitting members. The English list is empty.
# A member's profiles in the two languages have different IDs and don't link to each
# other, so each is emitted as its own entity and they are merged by deduplication.
LIST_URLS = {
    "rus": "https://sovrep.gov.by/ru/senators-ru/",
    "bel": "https://sovrep.gov.by/by/senators-by/",
}

PARAGRAPH_BREAK = "\u2029"

# The biography has a sentence carrying the date of birth, e.g. "Родилась 25 сентября
# 1960 года в городе Полоцке" in Russian or "Нарадзілася 25 верасня 1960 года ў горадзе
# Полацку" in Belarusian. The space after "года" is sometimes missing, so the captured
# date ends at the year. A Belarusian biography can also open with the date itself.
BORN_DATE = {
    "rus": re.compile(r"^Родил(?:ся|ась)\s+(\d{1,2}\s+[а-я]+\s+\d{4})", re.MULTILINE),
    "bel": re.compile(
        r"(?:\A|^Нарадзі(?:ўся|лася)\s+)(\d{1,2}\s+[а-яіў]+\s+\d{4})", re.MULTILINE
    ),
}


def extract_biography(detail_page: Element) -> str:
    """Return the biography with one paragraph per line.

    Paragraphs are variously p elements, divs, or text directly in the container before,
    between or after those, so the text is split wherever a block starts or ends.
    """
    biography_el = h.xpath_element(detail_page, '//div[@id="biography_info"]')
    for block in h.xpath_elements(biography_el, ".//p | .//div | .//br"):
        block.text = PARAGRAPH_BREAK + (block.text or "")
        block.tail = PARAGRAPH_BREAK + (block.tail or "")
    text = h.element_text(biography_el, squash=False)
    paragraphs = [squash_spaces(part) for part in text.split(PARAGRAPH_BREAK)]
    return "\n".join(part for part in paragraphs if part)


def crawl_member(
    context: Context,
    source_url: str,
    lang: str,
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
    person.add("name", name, lang=lang)
    if lang == "rus":
        apply_translit_full_name(context, person, LangText(name, lang))
    person.add("sourceUrl", source_url)
    # Members of the Council of the Republic must be citizens of Belarus (Constitution
    # of the Republic of Belarus, Article 92).
    # https://www.constituteproject.org/constitution/Belarus_2004
    person.add("citizenship", "by")

    biography = extract_biography(detail_page)
    person.add("notes", biography, lang=lang)
    matches = BORN_DATE[lang].findall(biography)
    if len(matches) == 1:
        h.apply_date(person, "birthDate", matches[0])

    occupancy = h.make_occupancy(
        context, person, position, categorisation=categorisation
    )
    if occupancy is None:
        return
    context.emit(occupancy)
    context.emit(person)


def crawl_list(
    context: Context,
    lang: str,
    position: Entity,
    categorisation: PositionCategorisation,
) -> None:
    # sovrep.gov.by times out connections from outside Belarus, so go via Zyte.
    # Each member's photo links to the same page as their name, so select only the latter.
    xpath = '//a[@class="senator_item_title"]/@href'
    doc = zyte_api.fetch_html(
        context,
        LIST_URLS[lang],
        unblock_validator=xpath,
        html_source="httpResponseBody",
        geolocation="BY",
        cache_days=1,
        absolute_links=True,
    )
    for member_link in h.xpath_strings(doc, xpath):
        crawl_member(context, member_link, lang, position, categorisation)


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

    for lang in LIST_URLS:
        crawl_list(context, lang, position, categorisation)
