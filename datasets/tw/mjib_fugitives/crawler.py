import re
from urllib.parse import parse_qs, urlparse

from zavod import Context
from zavod import helpers as h
from zavod.entity import Entity
from zavod.stateful.review import assert_all_accepted
from zavod.util import Element

REGEX_MASKED_BIRTH_DATE = re.compile(r"^(\d{4})/\*\*/\*\*$")
REGEX_WARRANT_DATE = re.compile(r"^(\d{2,4})[./](\d{1,2})[./](\d{1,2})$")
REGEX_BILINGUAL = re.compile(r"^([^A-Za-z]+?)\s*/?\s*([A-Za-z].*)$")


def url_query_param(url: str, name: str) -> str:
    values = parse_qs(urlparse(url).query).get(name, [])
    assert len(values) == 1, (name, url)
    return values[0]


def warrant_date(value: str) -> str:
    """Normalise a warrant date, converting Republic of China calendar years.

    Older records give the year in the ROC calendar (year 1 = 1912), with dots
    or slashes as separators. Values that don't look like a date pass through
    unchanged so the date cleaning can reject or look them up.
    """
    match = REGEX_WARRANT_DATE.match(value)
    if match is None:
        return value
    year, month, day = (int(part) for part in match.groups())
    if year < 1000:
        year += 1911
    return f"{year}/{month}/{day}"


def add_bilingual(entity: Entity, prop: str, value: str) -> None:
    """Add a cell holding Chinese text, optionally followed by its English rendering.

    Many records give the authority and offence as "臺灣臺北地方檢察署 Taiwan
    Taipei District Prosecutors Office", sometimes without a space or with a
    slash between the two. The Chinese part never contains Latin letters.
    """
    if value[:1].isascii() and value[:1].isalpha():
        entity.add(prop, value, lang="eng")
        return
    match = REGEX_BILINGUAL.match(value)
    if match is None:
        entity.add(prop, value, lang="zho")
        return
    entity.add(prop, match.group(1), lang="zho")
    entity.add(prop, match.group(2), lang="eng")


def parse_record(doc: Element, url: str) -> dict[str, str]:
    """Read the label/value list of a fugitive detail page into a dict."""
    items = h.xpath_elements(
        doc, '//h1[contains(text(), "通緝犯資料明細")]/following::ul[1]/li'
    )
    record: dict[str, str] = {}
    for item in items:
        divs = h.xpath_elements(item, "./div")
        if len(divs) == 0:
            h.xpath_element(item, "./img")
            continue
        assert len(divs) == 2, (url, len(divs))
        label = h.element_text(divs[0])
        assert label not in record, (label, url)
        record[label] = h.element_text(divs[1])
    assert len(record) > 0, url
    return record


def crawl_person(context: Context, url: str) -> None:
    doc = context.fetch_html(url, cache_days=7)
    record = parse_record(doc, url)

    person = context.make("Person")
    person.id = context.make_slug(url_query_param(url, "uid"))
    h.apply_reviewed_names(
        context, person, original=h.Names(name=record.pop("中文姓名")), lang="zho"
    )
    person.add("name", record.pop("英文姓名"), lang="eng")
    birth_date = record.pop("出生年月日")
    match = REGEX_MASKED_BIRTH_DATE.match(birth_date)
    assert match is not None, (birth_date, url)
    person.add("birthDate", match.group(1))
    person.add("idNumber", record.pop("身分證統一編號"))
    person.add("passportNumber", record.pop("護照號碼"))
    person.add("country", "tw")
    person.add("topics", "wanted")
    person.add("sourceUrl", url)
    # Probable date and place of flight.
    record.pop("可能潛逃時間")
    record.pop("可能潛逃地點")

    sanction = h.make_sanction(context, person)
    # The warrant is issued by a court or prosecutors' office, not the publisher.
    sanction.pop("authority")
    add_bilingual(sanction, "authority", record.pop("通緝機關"))
    h.apply_date(sanction, "listingDate", warrant_date(record.pop("通緝時間")))
    add_bilingual(sanction, "reason", record.pop("通緝罪名"))
    sanction.add("summary", record.pop("涉嫌事實"), lang="zho")
    context.audit_data(record)

    context.emit(person)
    context.emit(sanction)


def crawl(context: Context) -> None:
    doc = context.fetch_html(context.data_url, absolute_links=True)
    pager = h.xpath_elements(doc, '//a[contains(@href, "Crimes_List?page=")]')
    assert len(pager) > 0, "No pagination links on the list page"
    page_count = max(int(url_query_param(a.get("href", ""), "page")) for a in pager)

    seen: set[str] = set()
    for page in range(1, page_count + 1):
        if page > 1:
            doc = context.fetch_html(
                context.data_url, params={"page": page}, absolute_links=True
            )
        links = h.xpath_elements(doc, '//a[contains(@href, "Crimes_Detail?uid=")]')
        assert len(links) > 0, f"No fugitive links on page {page}"
        for link in links:
            url = link.get("href")
            assert url is not None, "Fugitive link has no href"
            if url in seen:
                continue
            seen.add(url)
            crawl_person(context, url)

    assert_all_accepted(context, raise_on_unaccepted=False)
