from collections.abc import Sequence
from typing import Any, cast

from normality import squash_spaces

from zavod import Context
from zavod import helpers as h
from zavod.extract.zyte_api import fetch_html
from zavod.util import Element


def get_element_text(
    doc: Element, xpath_value: str, to_remove: Sequence[str] = ()
) -> str:
    """Extract text from from an xpath

    Args:
        doc (Element): HTML Tree
        xpath_value (str):  xpath to extract text from
        to_remove (list, optional): string to remove in the extracted text.
    """
    # The xpath expressions passed here return either elements or text nodes,
    # which the try/except below distinguishes at runtime.
    element_tags = cast(list[Any], doc.xpath(xpath_value))

    tag_list = []
    for tag in element_tags:
        try:
            tag_list.append(tag.text_content())
        except AttributeError:  #  node is already a text content
            tag_list.append(tag)
    element_text = "".join(tag_list)

    for string in to_remove:
        element_text = element_text.replace(string, "")

    return squash_spaces(element_text.strip())


def crawl(context: Context) -> None:
    person_xpath = './/div[@class="wanted-card"]//div[@class="button-container"]/a'
    doc = fetch_html(
        context,
        context.data_url,
        person_xpath,
        html_source="httpResponseBody",
        cache_days=1,
        absolute_links=True,
    )

    for url in h.xpath_strings(doc, person_xpath + "/@href"):
        crawl_person(context, url)


def crawl_person(context: Context, url: str) -> None:
    unblock_xpath = './/li[contains(@class, "usa-sidenav__item")]'
    doc = fetch_html(
        context, url, unblock_xpath, html_source="httpResponseBody", cache_days=1
    )

    name_xpath = './/li[contains(@class, "usa-sidenav__item")]//a[contains(@class, "usa-current")]//span/text()'
    name = h.xpath_string(doc, name_xpath)

    alias = get_element_text(
        doc,
        ".//strong[contains(text(),'ALIASES:')]/following-sibling::text()[1]",
        to_remove=["“", "”"],
    )

    date_of_birth = get_element_text(
        doc, ".//strong[contains(text(),'DOB')]/following-sibling::text()[1]"
    )
    nationality = get_element_text(
        doc, ".//strong[contains(text(),'NATION')]/following-sibling::text()[1]"
    ).split("/")

    citizenship = get_element_text(
        doc, ".//strong[contains(text(),'CITIZENSHIP')]/following-sibling::text()[1]"
    ).split("/")

    height = get_element_text(
        doc, ".//strong[contains(text(),'HEIGHT')]/following-sibling::text()[1]"
    )
    weight = get_element_text(
        doc, ".//strong[contains(text(),'WEIGHT')]/following-sibling::text()[1]"
    )
    hair = get_element_text(
        doc, ".//strong[contains(text(),'HAIR COLOR')]/following-sibling::text()[1]"
    )
    eyes = get_element_text(
        doc, ".//strong[contains(text(),'EYE COLOR')]/following-sibling::text()[1]"
    )
    case_summary = get_element_text(
        doc, '//h2[contains(text(), "CASE")]//following-sibling::p'
    )

    links = h.xpath_strings(
        doc, './/h2[contains(text(), "CASE")]//following-sibling::ul//a/@href'
    )

    person_id = url.split("/")[-1]

    person = context.make("Person")
    person.id = context.make_slug(person_id)
    person.add("name", name)
    person.add("topics", "crime")
    person.add("topics", "wanted")
    person.add("sourceUrl", url)
    person.add("alias", alias.split(","))
    h.apply_date(person, "birthDate", date_of_birth)
    person.add("summary", case_summary)
    person.add("notes", f"Relevant links: {', '.join(links)}")
    person.add("nationality", nationality)
    person.add("citizenship", citizenship)
    person.add("height", height)
    person.add("weight", weight)
    person.add("hairColor", hair)
    person.add("eyeColor", eyes)

    context.emit(person)
