# Imiona i nazwisk
# Pseudonim
# Data urodzenia
# Miejsce urodzenia
# Rodzaj i nr dokumentu stwierdzającego tożsamość
# Inne informacje
# Uzasadnienie wpisu na listę
# Data umieszczenia na liście
#
# Names and surnames
# Pseudonym
# Date of birth
# Place of birth
# Type and number of the identity document
# Other informations
# Justification for entry on the list
# Date of listing

from normality import collapse_spaces
from python_calamine import CalamineWorkbook
from rigour.mime.types import XLSX

from zavod import Context
from zavod import helpers as h
from zavod.extract import zyte_api
from zavod.shed.un_sc import Regime, get_legal_entities, get_persons, load_un_sc

PROGRAM_KEY = "PL-AML118"
UN_SC_PREFIXES = [Regime.TALIBAN, Regime.DAESH_AL_QAIDA]

PSEUDONYM_SPLITS = ["a) ", "b) ", "c) "]


def crawl_row(context: Context, row: dict[str, str | None]) -> None:
    entity = context.make("Person")
    name = row.pop("imiona_i_nazwiska")
    birthplace = row.pop("miejsce_urodzenia")
    entity.id = context.make_id(birthplace, name)
    entity.add("name", name)
    entity.add("alias", h.multi_split(row.pop("pseudonim"), PSEUDONYM_SPLITS))
    assert birthplace is not None
    birth_country = birthplace.split(",")[-1]
    entity.add("birthPlace", birthplace, lang="pol")
    entity.add("birthCountry", birth_country, lang="pol")
    h.apply_date(entity, "birthDate", row.pop("data_urodzenia"))

    other_information = row.pop("inne_informacje")
    res = context.lookup("other_information", other_information, warn_unmatched=True)
    if res:
        entity.add(
            "nationality",
            res.properties.get("nationality"),
            lang="pol",
            original_value=other_information,
        )
        entity.add(
            "country",
            res.properties.get("country"),
            lang="pol",
            original_value=other_information,
        )
        entity.add(
            "address",
            res.properties.get("address"),
            lang="pol",
            original_value=other_information,
        )

    entity.add("topics", "sanction")
    sanction = h.make_sanction(context, entity, program_key=PROGRAM_KEY)
    h.apply_date(sanction, "listingDate", row.pop("data_umieszczenia_na_liscie"))
    reason = row.pop("uzasadnienie_wpisu_na_liste")
    assert reason is not None
    sanction.add(
        "reason",
        collapse_spaces(reason),
        lang="pol",
    )
    sanction.add(
        "sourceUrl",
        row.pop("uzasadnienie_wpisu_na_liste_url"),
        lang="pol",
    )

    context.emit(entity)
    context.emit(sanction)

    context.audit_data(
        row,
        ignore=[
            "lp",  # ID, we don't trust this to be stable
        ],
    )


def crawl(context: Context) -> None:
    url = context.dataset.url
    assert url is not None
    xlsx_link_xpath = ".//a[@class='file-download' and contains(text(), 'art. 118 ust. 1 pkt 2 (wersja xlsx)')]"
    doc = zyte_api.fetch_html(
        context,
        url,
        xlsx_link_xpath,
        html_source="httpResponseBody",
        geolocation="pl",
        absolute_links=True,
    )
    xlsx_link_elements = h.xpath_elements(doc, xlsx_link_xpath)
    if len(xlsx_link_elements) != 1:
        raise RuntimeError("Could not find XLSX link element")

    xlsx_url = xlsx_link_elements[0].get("href")
    assert xlsx_url is not None

    # Assert the hash of the page content for <article class="article-area__article ">
    article = doc.find(".//article[@class='article-area__article ']")
    expected_page_hash = "30aca6ba4b245649db4bee16e0798d661080bd9a"
    if not h.assert_dom_hash(article, expected_page_hash, text_only=True):
        context.log.warning(
            "Page hash has changed. Verify that the lists referenced on the page are the 118 ust. 1 pkt 2, the UNSC Taliban list (resolution 1988 (2011)), and UNSC Al Qaida list (resolution 2253 (2015)). If any lists have been added or removed, update the crawler, otherwise just update the hash"
        )

    _, _, _, path = zyte_api.fetch_resource(
        context,
        "source.xlsx",
        xlsx_url,
        expected_media_type=XLSX,
        geolocation="pl",
    )
    context.export_resource(path, XLSX, title=context.SOURCE_TITLE)

    wb = CalamineWorkbook.from_path(path)
    assert len(wb.sheet_names) == 1, wb.sheet_names
    sheet = wb.get_sheet_by_index(0, load_hyperlinks=True)
    for row in h.parse_xlsx_sheet(context, sheet=sheet, extract_links=True):
        crawl_row(context, row)

    # UN Security Council stubs
    un_sc_meta, un_sc_doc = load_un_sc(context)
    assert un_sc_meta.prefix is not None

    for _node, entity in get_persons(
        context, un_sc_meta.prefix, un_sc_doc, UN_SC_PREFIXES
    ):
        context.emit(entity)

    for _node, entity in get_legal_entities(
        context, un_sc_meta.prefix, un_sc_doc, UN_SC_PREFIXES
    ):
        context.emit(entity)
