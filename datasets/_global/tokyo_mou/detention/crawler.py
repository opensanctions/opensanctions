from datetime import datetime
import re

from lxml.html import HtmlElement, fragment_fromstring, tostring

from zavod import Context, helpers as h

START_YEAR = 2019
START_MONTH = 1
REGEX_AMPERSAND = re.compile(r"&? ?amp;", re.IGNORECASE)
UNKNOWN = {"unknown", "unknow"}


def clean_name(name: str) -> str:
    name = REGEX_AMPERSAND.sub("&", name)
    return name


def is_future_month(year: int, month: int, now: datetime) -> bool:
    return (year > now.year) or (year == now.year and month > now.month)


def emit_linked_org(
    context: Context,
    vessel_id: str | None,
    names: str | None,
    role: str,
    start_date: str | None,
    schema: str,
) -> None:
    for name in h.multi_split(names, ";"):
        entity = context.make(schema)
        entity.id = context.make_id("entity", name)
        entity.add("name", name)
        context.emit(entity)

        link = context.make("UnknownLink")
        link.id = context.make_id(vessel_id, entity.id, role)
        link.add("role", role)
        link.add("subject", entity.id)
        link.add("object", vessel_id)
        h.apply_date(link, "date", start_date)
        context.emit(link)


def crawl_row(
    context: Context, row: dict[str, str | None], reasons_cell: HtmlElement
) -> None:
    ship_name = row.pop("Ship Name")
    imo = row.pop("IMO No.")
    company_name = row.pop("Company")

    vessel = context.make("Vessel")
    vessel.id = context.make_id(ship_name, imo)
    vessel.add("name", ship_name)
    vessel.add("imoNumber", imo)
    vessel.add("flag", row.pop("Ship Flag"))
    vessel.add("buildDate", row.pop("Year of build"))
    gross_tonnage = row.pop("Gross Tonnage")
    if gross_tonnage is not None:
        h.apply_number(vessel, "grossRegisteredTonnage", gross_tonnage)
    vessel.add("type", row.pop("Ship Type"))
    vessel.add("topics", "mare.detained")

    start_date = row.pop("Date of detention")
    if company_name:
        company_name = company_name.replace("& #44;", ",")
        if company_name.lower() not in UNKNOWN:
            emit_linked_org(
                context,
                vessel.id,
                clean_name(company_name),
                "Company",
                start_date,
                "Company",
            )

    related_ros = row.pop("Related ROs")
    if related_ros:
        emit_linked_org(
            context,
            vessel.id,
            clean_name(related_ros),
            "Related Recognised Organization",
            start_date,
            "Organization",
        )
    class_soc = row.pop("Classification society")
    if class_soc:
        emit_linked_org(
            context,
            vessel.id,
            clean_name(class_soc),
            "Classification society",
            start_date,
            "Organization",
        )

    end_date = row.pop("Date of release", None)
    markup = tostring(reasons_cell, encoding="unicode")
    reason = [
        fragment_fromstring(part, create_parent=True).text_content().strip()
        for part in h.split_html_newline_tags(markup)
    ]
    reason = [r for r in reason if r]
    # key is type-ignored to avoid a re-key
    sanction = h.make_sanction(
        context,
        vessel,
        start_date=start_date,
        end_date=end_date,
        key=[start_date, end_date, sorted(reason)],  # type: ignore
    )
    sanction.add("reason", reason)

    if h.is_active(sanction):
        vessel.add("topics", "reg.warn")

    context.emit(vessel)
    context.emit(sanction)

    context.audit_data(row, ["Place of detention", "Nature of deficiencies", "�"])


def crawl(context: Context) -> None:
    now = datetime.utcnow()
    year = START_YEAR
    month = START_MONTH
    while (year, month) <= (now.year, now.month):
        # Break if the month is in the future
        if is_future_month(year, month, now):
            break
        data = {
            "Mode": "DetList",
            "MOU": "TMOU",
            "Src": "online",
            "Type": "Auth",
            "Month": f"{month:02}",  # pad month to two digits
            "Year": str(year),
            "SaveFile": "",
        }
        doc = context.fetch_html(
            context.data_url, data=data, method="POST", cache_days=1
        )
        tables = h.xpath_elements(doc, "//table[@cellspacing=1]")
        if len(tables) == 0 and (year, month) == (now.year, now.month):
            # Early in a month the source has no detentions to list yet and leaves out
            # the whole table. Every past month has detentions, so there it still fails.
            context.log.info(
                "No detentions listed yet for the current month",
                year=year,
                month=month,
            )
            break
        table = h.xpath_element(doc, "//table[@cellspacing=1]")
        for row in h.parse_html_table(
            table, header_tag="td", skiprows=1, slugify_headers=False
        ):
            crawl_row(context, h.cells_to_str(row), row.pop("Nature of deficiencies"))

        # Increment month and roll over year
        if month == 12:
            month = 1
            year += 1
        else:
            month += 1
