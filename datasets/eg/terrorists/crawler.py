from typing import Any

from normality import collapse_spaces
from python_calamine import CalamineWorkbook
from rigour.mime.types import XLSX

from zavod import Context
from zavod import helpers as h
from zavod.extract import zyte_api

DATE_SPLITS = [
    " arab ",
    " مد القرار",  # Decision extended
    " مد الإدراج",  # Listing extended
    " إعادة النشر في",  # Republished in
    "المد في ",  # extended in
    "إعادة المد في",  # re-extend in
    "مد الادراج",  # Listing extended
    "اعادة الادراج",  # Re-listing
    "اعاداة ادراج",  # Re-listing
    "اعادة ال",  # Re-
    "اعادة",  # re-
    "إعادة",  # re-
    "إعادة إدراج في",  # re-insert in
    "نشر",  # publish
    "إدراج في",  # insert
    "الإدراج",  # inclusion
]
PROGRAM_KEY = "EG-UNSC1373"


def arabic_to_latin(arabic_date: str) -> str:
    arabic_numerals = "٠١٢٣٤٥٦٧٨٩"
    latin_numerals = "0123456789"
    transtable = str.maketrans(arabic_numerals, latin_numerals)
    return arabic_date.translate(transtable)


def clean_date(date_str: str) -> list[str]:
    if not date_str:
        return []
    latin_date = arabic_to_latin(date_str)
    return h.multi_split(collapse_spaces(latin_date), DATE_SPLITS)


def crawl_terrorist(context: Context, input_dict: dict[str, Any]) -> None:
    name = input_dict.pop("name")
    case_number = input_dict.pop("case_number")

    person = context.make("Person")
    person.id = context.make_id(name, case_number)
    person.add("name", name)
    person.add("name", input_dict.pop("name_english"), lang="eng")
    person.add("alias", input_dict.pop("name_english_alt_1"), lang="eng")
    person.add("alias", input_dict.pop("name_english_alt_2"), lang="eng")
    person.add("alias", input_dict.pop("alias"))
    person.add("nationality", input_dict.pop("nationality"), lang="ara")
    person.add("country", "eg")
    person.add("passportNumber", input_dict.pop("passport"))
    person.add("idNumber", input_dict.pop("national_id"))
    person.add("topics", "sanction.counter")

    sanction = h.make_sanction(context, person, key=case_number)
    h.apply_dates(
        sanction, "listingDate", clean_date(input_dict.pop("date_of_publication"))
    )
    sanction.add("description", f"Case number: {case_number}")
    sanction.add("authorityId", input_dict.pop("terrorist_designation_decision_number"))
    sanction.add(
        "description",
        f"Publication Page: {input_dict.pop('number_of_publication')}",
    )

    context.emit(person)
    context.emit(sanction)
    context.audit_data(input_dict)


def crawl_terrorist_entities(context: Context, input_dict: dict[str, Any]) -> None:
    name = input_dict.pop("name")
    case_number = input_dict.pop("case_number")

    if not name:
        return

    entity = context.make("LegalEntity")
    entity.id = context.make_id(name, case_number)
    entity.add("name", name)
    entity.add("country", "eg")
    entity.add("country", input_dict.pop("country"), lang="ara")
    entity.add("topics", "sanction.counter")
    # Both translated name columns are marked "unofficial translation" in the source.
    # "(literal)" flags a literal English rendering of the Arabic name.
    name_english = input_dict.pop("name_english")
    if name_english is not None:
        entity.add("alias", name_english.removesuffix(" (literal)"), lang="eng")
    name_foreign = input_dict.pop("name_foreign")
    if name_foreign is not None:
        entity.add("alias", name_foreign.split(" / "))

    gazette_issue = input_dict.pop("issue_in_official_gazette")
    sanction = h.make_sanction(
        context, entity, key=case_number + gazette_issue, program_key=PROGRAM_KEY
    )
    sanction.add("description", f"Case number: {case_number}")
    sanction.add("description", f"Issue in official gazette: {gazette_issue}")
    sanction.add("summary", input_dict.pop("updates"), lang="ara")

    context.emit(entity)
    context.emit(sanction)
    context.audit_data(input_dict, ignore=["series"])


def crawl_legal_persons(context: Context, input_dict: dict[str, Any]) -> None:
    name = input_dict.pop("name")
    case_number = input_dict.pop("case_number")

    if not name:
        return

    entity = context.make("LegalEntity")
    entity.id = context.make_id(name, case_number)
    entity.add("name", name)
    entity.add("country", "eg")

    entity.add("address", input_dict.pop("headquarters"))
    entity.add("registrationNumber", input_dict.pop("commercial_registration_number"))
    entity.add("topics", "sanction.counter")

    gazette_issue = input_dict.pop("issue_in_official_gazette")
    sanction = h.make_sanction(context, entity, key=case_number + gazette_issue)
    sanction.add("description", f"Case number: {case_number}")
    sanction.add("description", f"Issue in official gazette: {gazette_issue}")
    sanction.add("summary", input_dict.pop("updates"), lang="ara")

    context.emit(entity)
    context.emit(sanction)
    context.audit_data(input_dict, ignore=["series"])


def crawl(context: Context) -> None:
    response = zyte_api.fetch_html(
        context,
        context.data_url,
        ".//*[@class='LinkStyle AutoDownload']",
        geolocation="eg",
        absolute_links=True,
    )

    excel_link = h.xpath_elements(
        response, ".//*[@class='LinkStyle AutoDownload']", expect_exactly=1
    )[0].get("href")
    assert excel_link is not None, "No Excel link found"
    _, _, _, path = zyte_api.fetch_resource(
        context, "list.xlsx", excel_link, XLSX, geolocation="eg"
    )
    context.export_resource(path, XLSX, title=context.SOURCE_TITLE)

    workbook = CalamineWorkbook.from_path(path)

    for item in h.parse_xlsx_sheet(
        context,
        workbook.get_sheet_by_name("الإرهابيين"),
        header_lookup=context.get_lookup("columns"),
    ):
        crawl_terrorist(context, item)

    for item in h.parse_xlsx_sheet(
        context,
        workbook.get_sheet_by_name("الكيانات الإرهابية"),
        skiprows=1,
        header_lookup=context.get_lookup("columns"),
    ):
        crawl_terrorist_entities(context, item)

    for item in h.parse_xlsx_sheet(
        context,
        workbook.get_sheet_by_name("الشخصيات الاعتبارية"),
        skiprows=1,
        header_lookup=context.get_lookup("columns"),
    ):
        crawl_legal_persons(context, item)

    assert len(workbook.sheet_names) == 3, workbook.sheet_names
