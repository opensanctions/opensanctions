from urllib.parse import parse_qs, urlencode, urljoin, urlparse

from lxml.etree import _Element

from zavod import Context, Entity
from zavod import helpers as h
from zavod.extract.zyte_api import fetch_html
from zavod.stateful.review import assert_all_accepted

FCA_URL = "https://www.fca.org.uk/"

# How the FCA marks clones in titles, as opposed to a firm called "Clone Capital".
CLONE_PHRASES = (
    "(clone)",
    "- clone",
    "clone of",
    "clones of",
    "clone firm",
    "clone fca",
    "cloned",
)
# Prefixes of the standard FCA disclaimer that ends the firm details.
DISCLAIMERS = (
    "Some firms may",
    "They may also",
    "Scammers may",
)
SECTION_XPATH = (
    ".//*[@id='section-unauthorised-firm-details' or @id='section-clone-firm-details']"
)


def is_website(part: str) -> bool:
    return "." in part and " " not in part and not part.startswith("@")


def apply_title_names(context: Context, entity: Entity, title: str) -> None:
    """Split a title like "Acme / Acme Ltd / @acme / acme.com" into its parts."""
    # "Acme (www.acme.com)"
    name, _, bracketed = title.removesuffix(")").rpartition(" (")
    if name and is_website(bracketed):
        title = f"{name} / {bracketed}"

    # Needs a space on one side, to spare "t/a" and URLs.
    parts = h.multi_split(title, [" / ", "/ ", " /"])
    # A separator inside brackets: leave the whole title to review.
    if any(part.count("(") != part.count(")") for part in parts):
        parts = [title]
    websites = [part for part in parts if is_website(part)]
    handles = [part for part in parts if part.startswith("@")]
    names = [part for part in parts if part not in websites + handles]
    if names:
        entity.add("website", websites)
        entity.add("weakAlias", handles)
    # Some firms are only known by their domain or handle, which is then the name.
    for name in names or parts:
        h.apply_reviewed_name_string(context, entity, string=name, llm_cleaning=True)


def apply_prop(context: Context, entity: Entity, label: str, value: str) -> None:
    value = value.strip().strip(",;")
    if not value:
        return
    prop = context.lookup_value("firm_details", label.lower())
    if prop is None:
        context.log.warning("Unhandled firm detail field", label=label, value=value)
        return
    elif prop in ("address", "notes"):
        entity.add(prop, value)
    elif prop == "name":
        # Repeats the warning list title, which is the name we use.
        return
    elif prop == "website":
        # e.g. "www.cederbergi.com; www.cederberge.com", "mftreasury.com / mftreasury.io",
        # "http://www.liffexchange.co; http://www.lifoex.org;, http://..."
        parts = h.multi_split(value, [",", "; ", " / ", " & "])
        entity.add(prop, [part.rstrip(";") for part in parts])
    else:
        entity.add(prop, h.multi_split(value, [","]))


def crawl_details_page(context: Context, entity: Entity, url: str) -> None:
    """Fetch the firm page, add its fields."""
    doc = fetch_html(
        context, url, ".//h1", html_source="httpResponseBody", cache_days=14
    )
    sections = h.xpath_elements(doc, SECTION_XPATH)
    if len(sections) == 0:
        return
    if sections[0].get("id") == "section-clone-firm-details":
        entity.add("topics", "corp.clone")

    label: str | None = None
    for p in h.xpath_elements(sections[0], ".//p"):
        strong = h.xpath_elements(p, "./strong")
        value = ((strong[0].tail or "") if strong else h.element_text(p) or "").strip()
        if strong:
            label = (h.element_text(strong[0]) or "").rstrip(":").strip()
            apply_prop(context, entity, label, value)
        elif label is not None:
            if value.startswith(DISCLAIMERS):
                break
            apply_prop(context, entity, label, value)


def crawl_item(context: Context, item: _Element) -> None:
    """Parse one warning list table row, build the entity, hand off to the detail page."""
    links = h.xpath_elements(item, "./th/a[@href]")
    if not links:
        return
    raw_name = h.element_text(links[0])
    title = h.strip_name_titles(context, raw_name)
    href = links[0].get("href")
    if not title or not href:
        return
    url = urljoin(FCA_URL, href)
    if not url.startswith(FCA_URL):
        context.log.warning("Skipping off-site warning link", url=url)
        return

    date_raw: str | None = None
    dates = h.xpath_elements(item, "./td[contains(@class,'published-date')]")
    if dates:
        date_raw = h.element_text(dates[0])

    entity = context.make("LegalEntity")
    entity.id = context.make_id(url)
    apply_title_names(context, entity, title)
    entity.add("sourceUrl", url)
    entity.add("topics", "reg.warn")
    # Older pages flag clones only in the title; check raw_name, as suffixes_strip
    # removes common annotations like "(Clone of FCA authorised firm)" from title.
    if any(phrase in raw_name.lower() for phrase in CLONE_PHRASES):
        entity.add("topics", "corp.clone")
    elif "clone" in raw_name.lower():
        context.log.warning("Unclear whether title marks a clone", title=raw_name)

    crawl_details_page(context, entity, url)

    sanction = h.make_sanction(context, entity)
    h.apply_date(sanction, "listingDate", date_raw)

    context.emit(entity)
    context.emit(sanction)


def crawl(context: Context) -> None:
    page = 0
    last_page: int | None = None
    ITEMS_XPATH = ".//div[contains(@class,'view-content')]//table/tbody/tr"
    while True:
        params = urlencode(
            {
                "items_per_page": 100,
                "order": "field_published_date",
                "sort": "desc",
                "page": page,
            }
        )
        url = f"{context.dataset.url}?{params}"
        doc = fetch_html(
            context,
            url,
            ITEMS_XPATH,
            html_source="httpResponseBody",
            # Lets a same-day rerun resume after a transient Zyte error.
            cache_days=1,
        )
        items = h.xpath_elements(doc, ITEMS_XPATH)
        if last_page is None:
            last_href = h.xpath_string(doc, ".//a[@title='Go to last page']/@href")
            last_page = int(parse_qs(urlparse(last_href).query)["page"][0])

        if not items:
            break
        for item in items:
            crawl_item(context, item)

        if not h.xpath_elements(doc, ".//a[@title='Go to next page']"):
            break
        page += 1

    if last_page is None or page < last_page:
        context.log.error(
            "Crawl ended before the last page", page=page, last_page=last_page
        )

    assert_all_accepted(context, raise_on_unaccepted=False)
