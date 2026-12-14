from typing import Any
import json
from urllib.parse import parse_qs, urlsplit
from datetime import datetime, timedelta
from lxml import html
from pydantic import BaseModel
from lxml.html import HtmlElement

from zavod import Context, settings
from zavod import helpers as h
from zavod.entity import Entity
from zavod.extract.llm import run_typed_text_prompt
from zavod.stateful.review import (
    TextSourceValue,
    assert_all_accepted,
    review_extraction,
)

BASE_URL = "https://www.nfa.futures.org"

LLM_MODEL_VERSION = "openai:gpt-5.4"
EXTRACT_PROMPT = """
Extract name by removing any parenthetical clauses and the
'et al' clause. For example:

X-Change Financial Access LLC et. al. (Peter Gordon Scheffler)

should return only

X-Change Financial Access LLC
"""


class EntityData(BaseModel):
    name: str


# Cutoff is later than earliest available year
def first_year() -> str:
    """Calculate min year for enforcements"""
    now = datetime.now()
    cutoff = timedelta(days=h.dates.MAX_ENFORCEMENT_DAYS)
    delta = now - cutoff
    return delta.strftime("%Y")


def fetch_csrf_token(context: Context, url: str) -> str:
    doc = context.fetch_html(url)
    return h.xpath_string(doc, ".//meta[@name='csrf-token']/@content")


def fetch_rows(context: Context) -> list[dict[str, Any]]:
    """Fetch the full listing from the JSON-RPC endpoint.

    The endpoint only answers requests that carry the session cookie and CSRF token
    handed out by the listing page, and answers everything else with a redirect to an
    error page rather than an error status.
    """
    url = context.dataset.url
    assert url is not None
    token = fetch_csrf_token(context, url)

    data = context.fetch_json(
        context.data_url,
        method="POST",
        data=json.dumps(
            {
                "method": "getEnforcementRegs",
                "params": [first_year(), settings.RUN_TIME.year],
            }
        ),
        headers={
            "Content-Type": "application/json",
            "Referer": url,
            "x-csrf-token": token,
            "x-requested-with": "XMLHttpRequest",
        },
    )
    rows = data["Result"]
    assert isinstance(rows, list) and len(rows), data.get("Message")
    return rows


def crawl_respondent(
    context: Context,
    case_id: str,
    anchor: HtmlElement,
    category: str,
    date: str,
) -> Entity | None:
    href = (anchor.get("href") or "").replace("\\", "/")
    url = (BASE_URL + href,)
    nfaid = parse_qs(urlsplit(href).query)["nfaid"][0]
    name_raw = h.multi_split(h.element_text(anchor), ["et al."])[0]

    entity = context.make("LegalEntity")
    entity.id = context.make_id(nfaid, name_raw)

    name = str(name_raw)
    if h.is_name_irregular(entity, name):
        source_value = TextSourceValue(
            key_parts=name,
            label="Name of extracted legal entity",
            text=name,
        )
        result = run_typed_text_prompt(
            context=context,
            prompt=EXTRACT_PROMPT,
            string=name,
            response_type=EntityData,
            model=LLM_MODEL_VERSION,
        )
        review = review_extraction(
            context=context,
            source_value=source_value,
            original_extraction=result,
            origin=LLM_MODEL_VERSION,
            crawler_version=1,
        )

        if not review.accepted:
            # The crawl warns about what's still outstanding once every record is read.
            return None
        if not review.extracted_data.name:
            context.log.warning("Accepted extraction has no name", entity_id=entity.id)
            return None
        name = review.extracted_data.name

    h.apply_name(entity, full=name)
    entity.add("topics", "reg.action")
    entity.add("sourceUrl", url)

    sanction = h.make_sanction(context, entity, key=case_id)
    sanction.add("authorityId", case_id)
    sanction.add("program", category)
    sanction.add("sourceUrl", url)
    h.apply_dates(
        sanction,
        "startDate",
        [
            date,
        ],
    )

    context.emit(entity)
    context.emit(sanction)

    return entity


def crawl_row(context: Context, row: dict[str, str]) -> None:
    case_id = row.pop("CASE_ID")
    category = row.pop("ACTION_CATEGORY_CODE")

    # Complaints are excluded. A complaint is the charging document that opens a disciplinary
    # case and states allegations that have not been adjudicated; respondents who were only
    # ever named in a complaint are therefore not in this dataset. Sanctions imposed —
    # fines, bars, suspensions, withdrawals — are published only on the per-case detail
    # pages, which NFA excludes from crawling, so this dataset records that an action was
    # taken but not what it imposed.
    if category == "COMPLAINTS":
        return

    date = row.pop("content_date_sort")
    headline = row.pop("HEADLINE_TEXT")
    fragment = html.fragment_fromstring(headline, create_parent="div")
    headline_text = h.element_text(fragment)
    anchors = h.xpath_elements(fragment, ".//a")
    href = (anchors[0].get("href") or "").replace("\\", "/")
    url = BASE_URL + href

    article = h.articles.make_article(
        context, url, key_extra=None, title=headline_text, published_at=date
    )
    article.id = context.make_id(url)

    documentations = 0
    for anchor in anchors:
        entity = crawl_respondent(context, case_id, anchor, category, date)

        if entity is not None:
            documentation = h.make_documentation(context, entity, article)
            documentations += 1
            context.emit(documentation)

    # only emit article if there are documentations
    if documentations > 0:
        context.emit(article)

    context.audit_data(
        row,
        ignore=[
            "CONTENT_DATE",
            "SORTORDER",
            "RULE_ID",
            "RULE_SECTION_ID",
            "RULE_SECTION_NAME",
        ],
    )


def crawl(context: Context) -> None:
    for row in fetch_rows(context):
        crawl_row(context, row)

    assert_all_accepted(context, crawler_version=1, raise_on_unaccepted=False)
