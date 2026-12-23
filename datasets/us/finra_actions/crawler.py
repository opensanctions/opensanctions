"""
# Occasional issues:

FINRA listing pages are newest-first and served through inconsistent caches.
Intermediate pages can temporarily render the "No results found" empty state
even though reruns later return rows; pagination can also drift if the listing
changes while a crawl is in progress. Stale Varnish entries can also return an
older slice of the (shifting) list, so records skip or duplicate across pages.

Mitigations:

- We sort by case ID (an unexposed but accepted sort key) instead of the
  default newest-first action date. Case IDs are near-unique, so the origin's
  unstable ordering among sort-key ties (which reshuffles rows across page
  boundaries between fetches under the date sort) has almost nothing to act
  on. New cases sort after older numeric IDs, close to the end of the
  listing (only some legacy `CE...` IDs follow them), so they shift only the
  last pages instead of every page.
- Every request carries a per-run `cache_bust` query parameter so Varnish
  treats each page URL as unique and fetches fresh from origin.
- The Zyte fetch validator requires a populated table and rejects the
  empty-state marker so those pages are retried and, if persistent, abort the
  crawl instead of emitting a partial run.
- The crawler aborts if the advertised last page changes after pagination has
  been established.
"""

import re
from secrets import token_urlsafe
from urllib.parse import parse_qs, urlencode, urljoin, urlparse

from lxml import html
from lxml.etree import _Element

from zavod import Context
from zavod import helpers as h
from zavod.extract import zyte_api

# Some case summaries are double-escaped at the source, so they render as
# literal `<p>...</p>` markup (with `&amp;` entities) in the table cell.
ESCAPED_PARAGRAPH_RE = re.compile(r"</?p>", re.IGNORECASE)


def crawl_item(context: Context, row: dict[str, _Element]) -> None:
    names = []
    name_els = row.pop("firms_individuals")
    # Each firm or individual has its own div, with an icon before the name. The
    # innermost divs keep names separate even if a wrapper div surrounds them.
    for name_el in h.xpath_elements(name_els, ".//div[not(.//div)]"):
        name = h.element_text(name_el)
        if not name:
            context.log.warning("No name found, page structure may have changed")
            continue
        names.extend(h.split_comma_names(context, name))
    case_summary = h.element_text(row.pop("case_summary"))
    if ESCAPED_PARAGRAPH_RE.search(case_summary) is not None:
        fragment = html.fragment_fromstring(case_summary, create_parent="div")
        case_summary = h.element_text(fragment)
    case_id_el = row.pop("case_id")
    case_id = h.element_text(case_id_el)
    source_url = case_id_el.get("href")
    if source_url is not None:
        source_url = urljoin(context.data_url, source_url)
    date = h.element_text(row.pop("action_date"))

    for name in names:
        entity = context.make("LegalEntity")
        entity.id = context.make_slug(name)

        # Catches names with embedded alias indicators, e.g.:
        # "Score Priority Corp. formerly known as Just2Trade Inc."
        # "CODA Markets Inc. (f/k/a PDQ ATS Inc.)"
        h.apply_reviewed_name_string(
            context,
            entity,
            string=name,
            llm_cleaning=True,
        )

        entity.add("topics", "reg.action")
        entity.add("country", "us")
        context.emit(entity)

        sanction = h.make_sanction(context, entity, key=case_id)
        description = f"{date}: {case_summary}"
        sanction.add("description", description)
        sanction.add("authorityId", case_id)
        sanction.add("sourceUrl", source_url)
        h.apply_date(sanction, "date", date)
        context.emit(sanction)

    context.audit_data(row, ignore=["document_type"])


def get_max_page(response: _Element) -> int | None:
    links = h.xpath_elements(response, ".//a[contains(@title, 'Go to last page')]")
    if len(links) == 0:
        # Intermediate result pages incorrectly showing "No Results Found" have
        # no pagination links.
        return None
    assert len(links) == 1, len(links)
    href = links[0].get("href", "")
    params = parse_qs(urlparse(href).query)
    return int(params["page"][0])


def fetch_page(context: Context, page_num: int, retries: int = 2) -> _Element:
    """Fetch given page number.

    Each request uses a new cache busting token.

    Retries also use a new cache busting token, since non-matching pages might
    be cached on their side."""
    # We've seen blank results pages which wouldn't match this validator

    # The empty state can render as a single-cell "No Results Found" table row.
    result_row_xpath = (
        ".//table[not(ancestor-or-self::*//div"
        "[contains(concat(' ', normalize-space(@class), ' '), ' view-empty ')])]"
        "//tr[count(td) > 1]"
    )
    params = {
        "order": "case_id",
        "sort": "asc",
        "page": page_num,
        "cache_bust": token_urlsafe(8),
    }
    url = f"{context.data_url}?{urlencode(params)}"
    try:
        # Zyte because occasional cloudflare javascript challenge.
        return zyte_api.fetch_html(context, url, result_row_xpath, absolute_links=True)
    except zyte_api.UnblockFailedException as e:
        if retries > 0:
            context.log.info(f"Retrying page {page_num} after {e}")
            return fetch_page(context, page_num=page_num, retries=retries - 1)
        else:
            raise


def crawl(context: Context) -> None:
    # Each page only displays 15 rows at a time. We determine the last page from
    # the pagination buttons because intermediate pages may report no results even
    # when later pages still have data.
    page_num = 0
    max_page = None
    ordering_warned = False
    while max_page is None or page_num <= max_page:
        context.log.info(f"Crawling page {page_num} of {max_page}")
        response = fetch_page(context, page_num)

        # Check the page count each iteration in case pagination changes.
        new_max = get_max_page(response)
        if new_max is not None:
            if max_page is None:
                max_page = new_max
            elif new_max != max_page:
                raise RuntimeError(
                    "FINRA pagination changed during crawl: "
                    f"expected last page {max_page}, got {new_max} "
                    f"on page {page_num}"
                )

        table = response.find(".//table")
        assert table is not None, "Validated FINRA page did not contain a table"

        for row in h.parse_html_table(table):
            # Drupal Views marks the cells of the column it sorts by with
            # `is-active`. The displayed case IDs do not reveal the sort key,
            # so this class is the only sign that the sort parameter applies.
            case_id_classes = row["case_id"].get("class", "").split()
            if "is-active" not in case_id_classes and not ordering_warned:
                context.log.warning(
                    "Listing is not sorted by case ID — is the sort parameter "
                    "still respected?",
                    case_id=h.element_text(row["case_id"]),
                    page=page_num,
                )
                ordering_warned = True
            crawl_item(context, row)

        page_num += 1
