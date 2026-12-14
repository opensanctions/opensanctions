import re
from time import sleep
from typing import Literal

from pydantic import BaseModel, Field
from zavod.context import Context
from zavod.extract.llm import run_typed_text_prompt
from zavod.stateful.review import (
    HtmlSourceValue,
    assert_all_accepted,
    review_extraction,
)
from zavod.util import Element

from zavod import helpers as h

LLM_MODEL = "openai:gpt-6.1-sol"

# Ensure never more than 10 requests per second
# https://www.sec.gov/about/privacy-information#security
SLEEP = 0.1
HEADERS = {
    "accept-language": "en-GB,en-US;q=0.9,en;q=0.8",
    "cache-control": "no-cache",
    "pragma": "no-cache",
    "priority": "u=0, i",
    "sec-ch-ua": '"Not;A=Brand";v="99", "Google Chrome";v="139", "Chromium";v="139"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"macOS"',
    "sec-fetch-dest": "document",
    "sec-fetch-mode": "navigate",
    "sec-fetch-site": "none",
    "sec-fetch-user": "?1",
    "upgrade-insecure-requests": "1",
    "user-agent": "OpenSanctions tech@opensanctions.org",
}


# e.g. lr-25757
# Sometimes without the first dash
# Sometimes with a letter at the end
# sometimes with -0 etc at the end
REGEX_RELEASE_ID = re.compile(r"^lr-?(\d{4,}\w*(?:-\d+)?)$")


Schema = Literal["Person", "Company", "LegalEntity"]
Status = Literal[
    "Filed",
    "Dismissed",
    "Settled",
    "Default judgement",
    "Final judgement",
    "Final consent judgement",
    "Consent judgement",
    "Supplemental consent order",
    "Other",
]


class Defendant(BaseModel):
    entity_schema: Schema = Field(
        description="Use LegalEntity if it isn't clear whether the entity is a person or a company."
    )
    name: str
    aliases: list[str] = Field(
        default=[],
        description=(
            "ONLY extract aliases that follow an explicit indication of an "
            '_alternative_ name, such as "also known as", "alias", "formerly", "aka", "fka". '
            "Otherwise the aliases field should just be an empty array. Acronyms or otherwise "
            "shortened forms of their name in parentheses used to refer to the entity in the "
            "rest of the article are NOT aliases and should be left out."
        ),
    )
    address: list[str] = Field(
        default=[],
        description=(
            "The addresses or even just the districts/states of the defendant, only if "
            "an address or location is specifically about the defendant. This is not "
            "for the district of the court."
        ),
    )
    country: list[str] = []
    status: Status = Field(
        description=(
            "The status of the enforcement action notice."
            " If `Other`, add the text used as the status in the source to `notes`. "
            "Never use gendered pronouns when the source text used they/them. Use the "
            "source text verbatim rather than rewriting it to fit the association with "
            "a single entity."
        )
    )
    notes: str | None = Field(
        default=None, description="Only used if `status` is `Other`."
    )


class Defendants(BaseModel):
    defendants: list[Defendant]


PROMPT = f"""
Extract the defendants subject to litigation announced in the attached article.
NEVER include relief defendants.
NEVER infer, assume, or generate values that are not directly stated in the source text.

Instructions for specific fields:

- entity_schema: {Defendant.model_fields["entity_schema"].description}
- address: {Defendant.model_fields["address"].description}
- country: Any countries the entity is indicated to reside, operate, or have been born or registered in.
- status: {Defendant.model_fields["status"].description}
- notes: {Defendant.model_fields["notes"].description}
- aliases: {Defendant.model_fields["aliases"].description}
"""


def strip_non_body_content(article_element: Element) -> None:
    for el in h.xpath_elements(
        article_element, ".//*[text()='U.S. SECURITIES AND EXCHANGE COMMISSION']"
    ):
        parent = el.getparent()
        assert parent is not None
        parent.remove(el)


def get_title(url: str, article_element: Element) -> str:
    title = h.xpath_element(
        article_element, ".//h1[contains(@class, 'page-title__heading')]"
    )
    return h.element_text(title, squash=False)


def get_case_numbers(article_element: Element) -> list[str]:
    case_numbers = []
    for h3 in h.xpath_elements(article_element, ".//h3"):
        h3_text = h.element_text(h3, squash=False).strip()
        if "No." in h3_text and "v." in h3_text:
            case_numbers.append(h3_text)
    return case_numbers


def get_release_id(url: str) -> str:
    path_suffix = url.split("/")[-1]
    match = REGEX_RELEASE_ID.search(path_suffix)
    assert match, f"Invalid release ID: {path_suffix}"
    return match.group(1)


def crawl_release(
    context: Context, date: str, url: str, see_also_urls: list[str]
) -> None:
    sleep(SLEEP)
    doc = context.fetch_html(url, headers=HEADERS, cache_days=15, absolute_links=True)
    article_xpath = (
        ".//div[contains(@class, 'node-details-layout__main-region__content')]"
    )
    article_element = h.xpath_elements(doc, article_xpath)[0]
    case_numbers = get_case_numbers(article_element)
    strip_non_body_content(article_element)
    release_id = get_release_id(url)
    source_value = HtmlSourceValue(
        key_parts=release_id,
        label="Litigation Release",
        element=article_element,
        url=url,
    )
    prompt_result = run_typed_text_prompt(
        context, PROMPT, source_value.value_string, Defendants, model=LLM_MODEL
    )
    review = review_extraction(
        context,
        source_value=source_value,
        original_extraction=prompt_result,
        origin=LLM_MODEL,
        crawler_version=1,
    )

    if not review.accepted:
        return

    for item in review.extracted_data.defendants:
        entity = context.make(item.entity_schema)
        # address and country are lists; make_id stringifies each part into the hash.
        # Keep the arguments as-is rather than reshaping them to fit the str | None
        # signature, which would change the hash and re-key existing entities.
        entity.id = context.make_id(item.name, item.address, item.country)  # type: ignore[arg-type]
        entity.add("name", item.name, origin=review.origin)
        if item.address != item.country:
            entity.add("address", item.address, origin=review.origin)
        entity.add("country", item.country, origin=review.origin)
        entity.add("alias", item.aliases, origin=review.origin)
        entity.add("topics", "reg.action")

        # Distinct actions should be distinct sanctions, while different releases
        # about the same action should end up in the same sanction. We use the list of
        # case numbers for this. There is normally only one case number per release,
        # but sometimes more, in which case sanction id might not be consistent between releases.
        # The id might also differ if the entity id differs based on differing address details
        # between releases.
        sanction = h.make_sanction(context, entity, key=str(case_numbers))
        h.apply_date(sanction, "date", date)
        sanction.add("sourceUrl", url)
        sanction.add("sourceUrl", see_also_urls)
        sanction.add("status", item.status, origin=review.origin)
        sanction.add("summary", item.notes, origin=review.origin)
        sanction.add("authorityId", release_id)

        article = h.make_article(
            context, url, title=get_title(url, doc), published_at=date
        )
        documentation = h.make_documentation(context, entity, article)

        context.emit(entity)
        context.emit(sanction)
        context.emit(article)
        context.emit(documentation)


def crawl_index_page(context: Context, doc: Element) -> bool:
    """Returns false if we should stop crawling."""
    table_xpath = ".//table[contains(@class, 'views-view-table')]"
    table = h.xpath_element(doc, table_xpath)
    for row in h.parse_html_table(table):
        enforcement_date = h.element_text(
            row["date_sort_descending"], squash=False
        ).strip()
        if not h.within_max_age(context, enforcement_date):
            return False
        action_cell = row["respondents"]
        action_link_xpath = (
            ".//div[contains(@class, 'release-view__respondents')]//a/@href"
        )
        url = h.xpath_strings(action_cell, action_link_xpath, expect_exactly=1)[0]
        if "see also" in h.element_text(action_cell, squash=False).lower():
            see_also_xpath = ".//span[contains(@class, 'media--view-mode-release-see-also-files')]//a/@href"
            see_also_urls = h.xpath_strings(action_cell, see_also_xpath)
            assert len(see_also_urls) > 0
        else:
            see_also_urls = []
        crawl_release(context, enforcement_date, url, see_also_urls)
    return True


def crawl(context: Context) -> None:
    next_url: str | None = context.data_url
    while next_url:
        context.log.info("Crawling index page", url=next_url)
        sleep(SLEEP)
        doc = context.fetch_html(next_url, headers=HEADERS, absolute_links=True)
        next_urls = h.xpath_strings(
            doc, ".//a[contains(@class, 'usa-pagination__next-page')]/@href"
        )
        assert len(next_urls) <= 1
        if next_urls:
            next_url = next_urls[0]
        else:
            next_url = None
        if not crawl_index_page(context, doc):
            break

    assert_all_accepted(context, crawler_version=1)
