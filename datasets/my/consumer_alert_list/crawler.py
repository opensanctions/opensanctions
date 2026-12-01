import re
from urllib.parse import urlencode, urljoin

from lxml import html
from normality import slugify, squash_spaces

from zavod import Context, helpers as h
from zavod.extract.zyte_api import fetch_html, fetch_json

REGEX_URLS = r"(https?://[^\s]+)"
API_URL = "https://www.bnm.gov.my/api/v1/data-table/render"
TABLE_BLOCK_XPATH = ".//div[@data-block='data-table-block']"
DETAIL_VALIDATOR = ".//h4[normalize-space()='General Information']"
DETAIL_ENTITIES_XPATH = (
    ".//span[normalize-space()='Entities']/following-sibling::div/div"
)
HEADERS = [
    "No",
    "Name of Unauthorised Entities / Individuals",
    "Website",
    "Date Added to Alert List",
]


def cell_text(cell_html: str, sep: str = " ") -> str:
    """Text of a table cell, with line breaks rendered as `sep`."""
    el = html.fragment_fromstring(cell_html, create_parent="div")
    for br in el.iter("br"):
        br.tail = sep + (br.tail or "")
    return h.element_text(el, squash=sep == " ")


def parse_names(cell_html: str) -> list[tuple[str, str | None]]:
    """Names in a list cell, each with the parenthesised qualifier following it.

    Each name is a link to the notice's detail page, on its own line, e.g.
    `<a>Ace Investment Bank</a>&nbsp;(potential clone entity)`.
    """
    cell = html.fragment_fromstring(cell_html, create_parent="div")
    names = [h.element_text(a) for a in h.xpath_elements(cell, ".//a")]
    lines = [squash_spaces(line) for line in cell_text(cell_html, "\n").split("\n")]
    lines = [line for line in lines if line]
    assert len(lines) == len(names), (lines, names)
    parsed: list[tuple[str, str | None]] = []
    for name, line in zip(names, lines):
        assert line.startswith(name), (line, name)
        qualifier = line[len(name) :].strip()
        if qualifier:
            assert qualifier.startswith("(") and qualifier.endswith(")"), line
            parsed.append((name, qualifier[1:-1].strip()))
        else:
            parsed.append((name, None))
    return parsed


def fetch_detail_entities(context: Context, url: str) -> list[dict[str, str]]:
    """Fields of each entity listed on a notice's detail page."""
    doc = fetch_html(
        context,
        url,
        DETAIL_VALIDATOR,
        html_source="httpResponseBody",
        cache_days=30,
    )
    entities = []
    for entity_el in h.xpath_elements(doc, DETAIL_ENTITIES_XPATH):
        fields = {}
        for label in h.xpath_elements(entity_el, "./div/span"):
            value = label.getnext()
            assert value is not None, url
            fields[h.element_text(label)] = h.element_text(value)
        entities.append(fields)
    return entities


def crawl_row(context: Context, row: dict[str, str]) -> None:
    """Emit the entities of a table row, given as cell HTML keyed by slugified header."""
    names_html = row.pop("name_of_unauthorised_entities_individuals")
    websites_text = cell_text(row.pop("website"))
    date = cell_text(row.pop("date_added_to_alert_list"))
    context.audit_data(row, ignore=["no"])

    cell = html.fragment_fromstring(names_html, create_parent="div")
    links = h.xpath_strings(cell, ".//a/@href")
    detail_urls = {urljoin(context.data_url, link) for link in links}
    assert len(detail_urls) == 1, detail_urls
    detail_url = detail_urls.pop()

    # The detail page has the registration numbers, but can omit names that
    # are on the list, so names are taken from the list.
    detail_entities = fetch_detail_entities(context, detail_url)
    reg_nos = {e["Name"]: e.get("Registration No.") for e in detail_entities}

    names = parse_names(names_html)
    for name, qualifier in names:
        if name not in reg_nos:
            context.log.info("Name not on detail page", name=name, url=detail_url)
        reg_no = reg_nos.get(name)

        entity = context.make("LegalEntity")
        entity.id = context.make_id(name, reg_no)
        if len(detail_entities) == 1 and len(names) == 1:
            # IDs of single-entity notices used to be derived from the name as
            # displayed on the list: with the registration number in brackets,
            # or otherwise including the qualifier.
            if reg_no is not None:
                old_id_text = f"{name} ({reg_no})"
            else:
                old_id_text = cell_text(names_html)
            context.rekey(context.make_id(old_id_text), entity.id)
        entity.add("name", name)
        entity.add("registrationNumber", reg_no)
        entity.add("topics", "poi")
        entity.add("sourceUrl", detail_url)

        if qualifier is not None:
            res = context.lookup("qualifier", qualifier)
            if res is None:
                context.log.warning("Unknown qualifier", qualifier=qualifier)
                entity.add("notes", qualifier)
            else:
                entity.add(res.prop, qualifier)
                entity.add("topics", res.topic)

        for website in re.findall(REGEX_URLS, websites_text):
            entity.add("website", website.strip(","))

        sanction = h.make_sanction(context, entity)
        h.apply_date(sanction, "startDate", date)

        context.emit(entity)
        context.emit(sanction)


def crawl(context: Context) -> None:
    # The page renders the first page of the table and its client-side script
    # fetches further pages from the data table API, identified by the CMS
    # keys on the table block.
    doc = fetch_html(
        context,
        context.data_url,
        TABLE_BLOCK_XPATH,
        html_source="httpResponseBody",
        cache_days=1,
    )
    block = h.xpath_element(doc, TABLE_BLOCK_XPATH)
    params = {
        "hostKey": block.get("data-host-key"),
        "blockKey": block.get("data-block-key"),
        "culture": block.get("data-culture"),
        "pageNumber": 1,
        "pageSize": 5000,
    }
    data = fetch_json(context, f"{API_URL}?{urlencode(params)}", cache_days=1)
    table = data["data"]
    assert table["totalPages"] == 1, table["totalPages"]

    header = html.fromstring(f"<table>{table['headerHtml']}</table>")
    headers = [h.element_text(th) for th in header.iter("th")]
    assert headers == HEADERS, headers
    keys = [slugify(text, sep="_") or "" for text in headers]

    for row in table["rows"]:
        assert not row["isHeader"] and not row["isGroupHeader"], row
        cells = row["cells"]
        assert len(cells) == len(keys), cells
        crawl_row(context, {key: cell["html"] for key, cell in zip(keys, cells)})
