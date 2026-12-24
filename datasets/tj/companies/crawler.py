import re
from time import sleep
from typing import Any

from lxml import html

from zavod import Context
from zavod import helpers as h

# Don't use the cache at all - the forms use unique session IDs each time.
CACHE_DAYS = None
RETRIES = 7
BASE_URL = "https://registry.andoz.tj/{section}.aspx?lang=ru"


def get_callback_pagination_params(page: int) -> str:
    """
    Returns the callback pagination params for the given page.
    Args:
        page: The page number.
    Returns:
        The callback pagination params as str.
    """
    if page > 9999:
        return f"c0:KV|2;[];GB|24;12|PAGERONCLICK7|PN{page};"
    if page > 999:
        return f"c0:KV|2;[];GB|23;12|PAGERONCLICK6|PN{page};"
    elif page > 99:
        return f"c0:KV|2;[];GB|22;12|PAGERONCLICK5|PN{page};"
    elif page > 9:
        return f"c0:KV|2;[];GB|21;12|PAGERONCLICK4|PN{page};"

    return f"c0:KV|2;[];GB|20;12|PAGERONCLICK3|PN{page};"


def fetch_form_params(context: Context, section: str) -> dict[str, Any]:
    """
    This is a helper function to make the first request and get the form params
    for ASP.NET form.
    Args:
        context: The context object for the current dataset.
        section: Registry section (physical, foreing, legal)
    Returns:
        The form params as a dict.
    """
    params: dict[str, str] = {}

    response = context.fetch_html(
        BASE_URL.format(section=section), cache_days=CACHE_DAYS
    )
    for s in response.findall(".//input[@type='hidden']"):
        name = s.get("name")
        value = s.get("value")
        if not name:
            continue
        params[name] = value or ""

    params["ASPxGridView1$DXSelInput"] = ""
    params["__CALLBACKID"] = "ASPxGridView1"
    params["DXScript"] = "1_44,1_76,2_34,2_41,2_33,1_69,1_67,2_36,2_27,1_54,3_7"
    params["__EVENTTARGET"] = ""
    params["__EVENTARGUMENT"] = ""
    params["ASPxTextBox1_Raw"] = "%"
    params["ASPxTextBox1"] = "%"
    params["ASPxComboBox1_VI"] = "3"
    params["ASPxComboBox1"] = "Наименование"
    params["ASPxComboBox1_DDDWS"] = "0:0:12000:792:80:0:-10000:-10000:1"
    params["ASPxComboBox1$DDD$L"] = "3"
    # looks roughly like an ASPX viewstate, basically some non-text mixed with a
    # page of results like
    #
    # EIN Name    Ru  subject d Date Reg  s INN
    # 0230002053  Ликвидирован    Қодиров Ҷамшед  16.03.5200  025103725
    # 7330000068  Ликвидирован    Худоиев Сайфудин    27.02.5200  735024277
    #
    params["ASPxGridView1$CallbackState"] = (
        "BwIHAgIERGF0YQaIBAAAAADT5AgA0+QIAAAAAAAKAAAAAAUAAAADRUlOA0VJTgcAAAZOYW"
        "1lUnUHTmFtZSBSdQcAAAdzdWJqZWN0B3N1YmplY3QHAAAIZERhdGVSZWcKZCBEYXRlIFJl"
        "ZwcAAARzSU5OBXMgSU5OBwAAAAAAAAcABwAHAAcABv//BwIKMDIzMDAwMjA1MwcCGNCb0L"
        "jQutCy0LjQtNC40YDQvtCy0LDQvQcCG9Ka0L7QtNC40YDQvtCyINK20LDQvNGI0LXQtAcC"
        "CjE2LjAzLjUyMDAHAgkwMjUxMDM3MjUHAAcABv//BwIKNzMzMDAwMDA2OAcCGNCb0LjQut"
        "Cy0LjQtNC40YDQvtCy0LDQvQcCH9Cl0YPQtNC+0LjQtdCyINCh0LDQudGE0YPQtNC40L0H"
        "AgoyNy4wMi41MjAwBwIJNzM1MDI0Mjc3BwAHAAb//wcCCjEyMzAwMDc0NjAHAhbQlNC10L"
        "nRgdGC0LLRg9GO0YnQuNC5BwIn0KHRg9C70LDQudC80L7QvdC+0LIg0JDQsdC00YPSk9Cw"
        "0YTQvtGABwIKMDUuMDYuNTAwOQcCCTEyNTIwODMyOAcABwAG//8HAgoyMzMwMDAxNzc3Bw"
        "IY0JvQuNC60LLQuNC00LjRgNC+0LLQsNC9BwIj0KHQsNGE0LDRgNC+0LIg0JTQsNCy0LvQ"
        "sNGC0YXRg9GH0LAHAgozMS4xMi4zMjAwBwIJMjM1MDAzOTcyBwAHAAb//wcCCjEyMzAwMT"
        "EyOTIHAhjQm9C40LrQstC40LTQuNGA0L7QstCw0L0HAh/QnNGD0YXQsNC80LDQtNC40LXQ"
        "siDQn9GD0LvQsNGCBwIKMTIuMTIuMzEyOAcCCTEyNTQzMTI4MwcABwAG//8HAgo2MDMwMD"
        "I1NzUxBwIY0JvQuNC60LLQuNC00LjRgNC+0LLQsNC9BwIb0KjQvtGF0L7St9Cw0LXQsiDT"
        "rtC60YLQsNC8BwIKMDMuMDMuMzAwOQcCCTYwNTA0MTUxNwcABwAG//8HAgowNDMwMDQwNT"
        "gyBwIW0JTQtdC50YHRgtCy0YPRjtGJ0LjQuQcCH9Ch0L7Qu9C40LXQsiDQodCw0LjQtNK3"
        "0LDQvNC+0LsHAgowMS4xMC4zMDA3BwIJMDQ1MzE3MjI0BwAHAAb//wcCCjA0MzAwMjY5Nz"
        "kHAhjQm9C40LrQstC40LTQuNGA0L7QstCw0L0HAhnQkNC30LjQvNC+0LIg0JHQsNGF0YDQ"
        "vtC8BwIKMjguMDQuMjUwMAcCCTA0NTE4NjkxNAcABwAG//8HAgowNTMwMDQxNTA5BwIW0J"
        "TQtdC50YHRgtCy0YPRjtGJ0LjQuQcCGdCd0L7RgNCx0L7QtdCyINCQ0YXQvNCw0LQHAgow"
        "OC4wNS4yMjA4BwIJMDU1MDcwNzU5BwAHAAb//wcCCjAzMzAwMTAwMzgHAhjQm9C40LrQst"
        "C40LTQuNGA0L7QstCw0L0HAhvQodCw0L3Qs9C+0LLQsCDQl9GD0LvRhNC40Y8HAgoxMS4x"
        "MC4yMjA3BwIJMDM1MTIyMTM4AgVTdGF0ZQdBBwUHAAIBBwECAQcCAgEHAwIBBwQCAQcABw"
        "AHAAcABQAAAIAJAgAJAgACAAMHBAIABwACAQXT5AgABwACAQcABwA="
    )
    params["__CALLBACKPARAM"] = "c0:KV|2;[];GB|20;12|PAGERONCLICK3|PN0;"

    return params


def crawl_page(
    context: Context,
    section: str,
    params: dict[str, str],
    page_number: int,
    retries: int,
) -> int:
    """
    Crawls a single page of the Tajikistan data portal and emits the data.
    Args:
        context: The context object for the current dataset.
        section: section of the registry (currently there are three)
        params: The form params to use for the request.
        page_number: The page number to crawl.
    Returns:
        The total number of pages.
    """
    context.log.info(f"Section {section} page {page_number}")
    if section == "physical":
        entity_type = "Person"
    elif section == "foreing":
        entity_type = "LegalEntity"
    elif section == "legal":
        entity_type = "Company"
    else:
        raise ValueError(f"Unknown section: {section}")

    local_params = params.copy()
    local_params["__CALLBACKPARAM"] = get_callback_pagination_params(page_number)
    url = BASE_URL.format(section=section)
    response = context.fetch_text(
        url=url, method="POST", data=local_params, cache_days=CACHE_DAYS
    )

    assert response is not None
    _, raw_payload = response.split("(", 1)
    raw_payload = raw_payload.strip("()")
    matches = re.search(r"'result':'(.*)'", raw_payload, re.MULTILINE | re.DOTALL)
    assert matches is not None, raw_payload

    # The DevExpress callback wraps the HTML in a JSON-style escaped string
    # literal (escaping `\'`, `\n`, `\/`, etc.). There's no clean stdlib way
    # to fully unescape it. But the only escape that actually breaks
    # downstream parsing is `\/` inside `<\/script>`: lxml doesn't recognize
    # that as a closing tag, so the <script> swallows the rest of the document
    # and our pagination xpath finds nothing. Targeted unescape is sufficient —
    # the remaining escapes live inside attribute values and script bodies,
    # where they don't affect our queries.
    dom = html.fromstring(matches.group(1).replace("\\/", "/"))
    pages = h.xpath_strings(
        dom, ".//td[contains(@class, 'dxpPageNumber_Office2003Blue')]/text()"
    )

    try:
        max_page = max(map(lambda x: int(x.strip("[]")), pages))
    except Exception:
        context.log.error(
            "Failed to parse max page",
            pages=pages,
            payload=raw_payload,
            section=section,
            page_number=page_number,
        )
        # example error seen here:
        # {'error':{'message':'Истекло время ожидания (Timeout). Время ожидания
        # истекло до завершения операции или сервер не отвечает.'}
        # translation:
        # Timeout has expired. The timeout occurred before the operation was
        # completed or the server did not respond.
        if retries > 0:
            seconds = 10 * (2 ** (RETRIES - retries))
            context.log.info("No pagination controls, retrying.", seconds=seconds)
            sleep(seconds)
            return crawl_page(
                context=context,
                section=section,
                params=params,
                page_number=page_number,
                retries=retries - 1,
            )
        else:
            context.log.error("Exceeded retries.", url=url, payload=raw_payload)
            raise

    headers: list[str | None] = []

    for cell in h.xpath_elements(dom, '//tr[@id="ASPxGridView1_DXHeadersRow0"]/td'):
        value = h.element_text(cell, squash=False)
        value = re.sub(r"\\[rnt]", "", value)
        headers.append(context.lookup_value("headers", value))
    if not all(headers):
        raise ValueError(f"Failed to translate some header: {headers}")
    data_rows = h.xpath_elements(
        dom,
        "descendant-or-self::*[@id = 'ASPxGridView1_DXMainTable']/"
        "descendant-or-self::*/tr[@class and contains(concat(' ', "
        "normalize-space(@class), ' '), ' dxgvDataRow_Office2003Blue')]",
    )
    if len(data_rows) == 0:
        if retries > 0:
            context.log.info("No data rows, retrying")
            sleep(2 ** (RETRIES - retries))
            return crawl_page(
                context=context,
                section=section,
                params=params,
                page_number=page_number,
                retries=retries - 1,
            )
        else:
            context.log.error("Exceeded retries.")
            raise RuntimeError("No data rows found")

    for tr in data_rows:
        cells = h.xpath_elements(tr, "td")

        values: list[str] = []
        for cell in cells:
            assert cell.text is not None
            values.append(cell.text.strip())
        item = dict(zip(headers, values))

        entity = context.make(entity_type)
        entity.id = context.make_id(f"TJ{entity_type}", item["ein"], item["inn"])
        entity.add("name", item["name"], lang="tgk")
        h.apply_date(entity, "incorporationDate", item["date_of_reg"])
        entity.add("status", item["status"])
        entity.add("country", "tj")

        # https://andoz.tj/docs/postanovleniya-pravitelstvo/Resolution__№323_ru.pdf
        # Раками Мушаххаси Андозсупоранда (РМА/INN) Идентификационный Номер Плательщика, Taxpayer Identification Number
        # Раками Ягонаи Мушаххас (РЯМ/EIN) Employer Identification number,
        # https://learn.microsoft.com/en-us/partner-center/reg-number-id
        entity.add("taxNumber", item["inn"])
        entity.add("registrationNumber", item["ein"])

        context.emit(entity)

    return max_page


def crawl(context: Context) -> None:
    """
    Main function to crawl and process data from the Unified State Register
    of the register of taxpayers.
    """

    for section in ["physical", "foreing", "legal"]:  # Yeah, foreiNG
        context.log.info(f"Processing section: {section}")

        # First we need to get the form params right
        form_params = fetch_form_params(context, section=section)

        num_pages = crawl_page(
            context=context,
            params=form_params,
            section=section,
            page_number=0,
            retries=RETRIES,
        )

        context.log.info(f"Total pages: {num_pages}")

        for page_number in range(1, num_pages + 1):
            crawl_page(
                context=context,
                section=section,
                params=form_params,
                page_number=page_number,
                retries=RETRIES,
            )
