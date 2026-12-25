import re
from dataclasses import dataclass

from zavod import Context, Entity
from zavod import helpers as h
from zavod.extract import zyte_api
from zavod.stateful.positions import PositionCategorisation, categorise

TOPICS = ["gov.national", "gov.legislative"]


@dataclass(frozen=True)
class Term:
    """A convocation. `period_end` is None for the sitting one."""

    url: str
    period_start: str
    period_end: str | None


def parse_date(context: Context, text: str) -> str:
    (date,) = h.extract_date(context.dataset, text, fallback_to_original=False)
    return date


def crawl_terms(context: Context) -> list[Term]:
    xpath = '//a[contains(@href, "/sozyvy-ru/view/")]'
    doc = zyte_api.fetch_html(
        context,
        context.data_url,
        unblock_validator=xpath,
        html_source="httpResponseBody",
        geolocation="BY",
        cache_days=1,
        absolute_links=True,
    )
    terms = []
    for link in h.xpath_elements(doc, xpath):
        label = h.element_text(link)
        # Labels look like "Седьмой созыв (с 06.12.2019 по 12.04.2024)", and the sitting
        # term has "по настоящее время" in place of the end date. Capture the start date
        # and whatever stands in the place of the end date.
        match = re.search(r"\(с (\d{2}\.\d{2}\.\d{4}) по (.+)\)$", label)
        assert match is not None, label
        start, end = match.groups()
        terms.append(
            Term(
                url=h.xpath_string(link, "./@href"),
                period_start=parse_date(context, start),
                period_end=(
                    None if end == "настоящее время" else parse_date(context, end)
                ),
            )
        )
    sitting_terms = [term for term in terms if term.period_end is None]
    assert len(sitting_terms) == 1, sitting_terms
    return terms


def crawl_member(
    context: Context,
    source_url: str,
    term: Term,
    end_date: str | None,
    position: Entity,
    categorisation: PositionCategorisation,
) -> None:
    detail_page = zyte_api.fetch_html(
        context,
        source_url,
        unblock_validator=".//h1/text()",
        html_source="httpResponseBody",
        geolocation="BY",
        # Most profiles belong to former members and the mandate dates come from the
        # term pages, so a stale profile only delays biography edits.
        cache_days=90,
    )
    name = h.element_text(h.xpath_element(detail_page, ".//h1"))
    paragraphs = [
        text
        for p in h.xpath_elements(detail_page, '//div[@id="biography_info"]//p')
        if (text := h.element_text(p))
    ]
    biography = "\n".join(paragraphs)
    # One line of the biography, usually the first, looks like "Родился 28 января 1965
    # года в городе Минске." ("Родилась" for women). Capture the day, month name and year
    # from a line which starts with that verb, so that no other date in the text matches.
    born_dates = re.findall(
        r"^Родил(?:ся|ась)\b[^\n]*?\b(\d{1,2} \w+ \d{4})\b", biography, re.MULTILINE
    )
    birth_date = parse_date(context, born_dates[0]) if len(born_dates) == 1 else None

    person = context.make("Person")
    # The profile URL of the same person can differ between terms.
    person.id = context.make_id(name, birth_date)
    person.add("name", name, lang="rus")
    person.add("birthDate", birth_date)
    person.add("sourceUrl", source_url)
    # Members of the Council of the Republic must be citizens of Belarus (Constitution
    # of the Republic of Belarus, Article 92).
    # https://www.constituteproject.org/constitution/Belarus_2004
    person.add("citizenship", "by")
    person.add("notes", biography, lang="rus")

    occupancy = h.make_occupancy(
        context,
        person,
        position,
        categorisation=categorisation,
        end_date=end_date,
        period_start=term.period_start,
        period_end=term.period_end,
        no_end_implies_current=term.period_end is None,
    )
    if occupancy is None:
        return
    context.emit(occupancy)
    context.emit(person)


def crawl_term(
    context: Context,
    term: Term,
    position: Entity,
    categorisation: PositionCategorisation,
) -> None:
    xpath = '//a[contains(@class, "senator_item_title")]'
    doc = zyte_api.fetch_html(
        context,
        term.url,
        unblock_validator=xpath,
        html_source="httpResponseBody",
        geolocation="BY",
        cache_days=1,
        absolute_links=True,
    )
    # Members are repeated under the leadership, the presidium and their committee.
    end_dates: dict[str, set[str]] = {}
    for link in h.xpath_elements(doc, xpath):
        member_url = h.xpath_string(link, "./@href")
        item_text = h.element_text(h.xpath_element(link, "./.."))
        # Members who left before the end of the term have a note like "(Дата досрочного
        # прекращения полномочий: 22.01.2026)" next to their name. Capture its date.
        early_end_dates = re.findall(
            r"\(Дата досрочного прекращения полномочий: (\d{2}\.\d{2}\.\d{4})\)",
            item_text,
        )
        end_dates.setdefault(member_url, set()).update(
            parse_date(context, date) for date in early_end_dates
        )

    for member_url, member_end_dates in end_dates.items():
        assert len(member_end_dates) <= 1, (member_url, member_end_dates)
        end_date = next(iter(member_end_dates), None)
        crawl_member(context, member_url, term, end_date, position, categorisation)


def crawl(context: Context) -> None:
    position = h.make_position(
        context,
        name="Member of the Council of the Republic of Belarus",
        country="by",
        topics=TOPICS,
        wikidata_id="Q15623433",
        lang="eng",
    )
    categorisation = categorise(context, position)
    if not categorisation.is_pep:
        context.log.warning("Position is not categorised as PEP", position=position.id)
        return
    context.emit(position)

    cutoff = h.earliest_term_start(TOPICS)
    for term in crawl_terms(context):
        if term.period_end is not None and term.period_end < cutoff:
            context.log.info("Term predates the PEP window; skipping", url=term.url)
            continue
        crawl_term(context, term, position, categorisation)
