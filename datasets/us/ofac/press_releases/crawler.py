from lxml.html import tostring
from zavod.stateful.review import (
    HtmlSourceValue,
    assert_all_accepted,
    review_extraction,
)

from zavod import Context
from zavod import helpers as h

from .extractor_v1 import DESIGNEES_EXTRACTOR, Designee


def crawl_item(
    context: Context,
    item: Designee,
    date: str,
    url: str,
    article_name: str,
    origin: str | None,
) -> None:
    entity = context.make(item.entity_schema)
    entity.id = context.make_id(item.name, *item.country)
    entity.add("name", item.name, origin=origin)
    nationality_prop = "nationality"
    if item.entity_schema != "Person":
        nationality_prop = "country"
    entity.add(nationality_prop, item.nationality, origin=origin)
    if entity.schema == "Vessel":
        entity.add("imoNumber", item.imo, origin=origin)
    entity.add("country", item.country, origin=origin)
    entity.add("alias", item.aliases, origin=origin)
    entity.add("sourceUrl", item.related_url, origin=origin)
    entity.add("sourceUrl", url)

    article = h.make_article(context, url, title=article_name, published_at=date)
    documentation = h.make_documentation(context, entity, article)

    context.emit(entity)
    context.emit(article)
    context.emit(documentation)


def crawl_press_release(context: Context, url: str) -> None:
    article = context.fetch_html(url, cache_days=7, absolute_links=True)
    names = article.findall(".//h2[@class='uswds-page-title']")
    assert len(names) == 1, f"Expected 1 title, got {len(names)}"
    article_name = h.element_text(names[0])
    article_content = article.findall(".//article[@class='entity--type-node']")
    for img in article.findall(".//img"):
        # Images pasted from Office carry a megabytes-long base64 copy of the graphic here.
        # lxml-stubs omit the pop(key, default) overload that accepts None
        img.attrib.pop("o:gfxdata", None)  # type: ignore[call-overload]
        img_src = img.get("src")
        if img_src is None or img_src.startswith("data:image"):
            img_parent = img.getparent()
            if img_parent is not None:
                img_parent.remove(img)
    assert len(article_content) == 1
    article_element = article_content[0]
    date = h.xpath_strings(article_element, ".//time[@class='datetime']/@datetime")[0]
    article_html = tostring(article_element, pretty_print=True, encoding="unicode")
    assert all([article_name, article_html, date]), "One or more fields are empty"

    source_value = HtmlSourceValue(
        key_parts=url,
        label="Press Release",
        element=article_element,
        url=url,
    )
    extraction = DESIGNEES_EXTRACTOR.run(context, source_value)
    review = review_extraction(
        context,
        source_value=source_value,
        original_extraction=extraction,
        origin=DESIGNEES_EXTRACTOR.model,
        crawler_version=DESIGNEES_EXTRACTOR.version,
    )
    if not review.accepted:
        return

    for item in review.extracted_data.designees:
        crawl_item(context, item, date, url, article_name, review.origin)


def crawl(context: Context) -> None:
    page = 0
    while True:
        base_url = f"https://ofac.treasury.gov/press-releases?page={page}"
        doc = context.fetch_html(base_url, absolute_links=True)
        table = h.xpath_elements(doc, ".//table[contains(@class, 'views-table')]")
        next_page = h.xpath_elements(
            doc, ".//a[contains(@class, 'usa-pagination__next-page')]"
        )
        if not table or not next_page:
            break
        assert len(table) == 1, "Expected exactly one table in the document"
        for row in h.parse_html_table(table[0]):
            links = h.links_to_dict(row.pop("press_release_link"))
            url = next(iter(links.values()))
            if url is None:
                continue
            # Filter out unwanted download/media links
            if "/news/press-releases/" not in url:
                continue  # skip this row
            if "/index.php/" in url:
                url = url.replace("/index.php/", "/")
            crawl_press_release(context, url)
        page += 1
        context.flush()
        assert page < 200

    # FIXME: This is different from enforcement lists in that it's really just supporting
    # information; so it might be more OK to allow partial emit. Turning this on to create
    # something to enrich on. - FL Sep 3, 2025

    assert_all_accepted(context, raise_on_unaccepted=False)
