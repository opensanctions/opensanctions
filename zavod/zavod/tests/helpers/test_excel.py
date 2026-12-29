from datetime import datetime
from pathlib import Path

import pytest
import xlrd  # type: ignore
from datapatch import Lookup
from openpyxl import Workbook, load_workbook
from openpyxl.worksheet.hyperlink import Hyperlink
from python_calamine import CalamineWorkbook, HyperlinksNotLoaded

from zavod.context import Context
from zavod.helpers.excel import (
    convert_excel_cell,
    convert_excel_date,
    parse_xls_sheet,
    parse_xlsx_sheet,
    parse_xlsx_sheet_openpyxl,
)
from zavod.tests.conftest import FIXTURES_PATH

XLS_BOOK = FIXTURES_PATH / "book.xls"
# Fields with blank-fallback headings created in Google Sheets by havinga a value
# in right-most most column (with blank header).
XLSX_BOOK = FIXTURES_PATH / "book.xlsx"


def test_excel_cell():
    book = xlrd.open_workbook(XLS_BOOK.as_posix())
    sheet = book.sheet_by_name("basic")
    row = sheet.row(0)
    cells = [convert_excel_cell(book, cell) for cell in row]
    assert cells[0] == "numeric"
    row = sheet.row(1)
    cells = [convert_excel_cell(book, cell) for cell in row]
    assert cells[0] == "1"
    assert cells[1] == "2023-07-26T00:00:00"


def test_excel_date():
    assert convert_excel_date(44876) == "2022-11-11T00:00:00"
    assert convert_excel_date(44876.0) == "2022-11-11T00:00:00"
    assert convert_excel_date("44876") == "2022-11-11T00:00:00"
    assert convert_excel_date("44876.0") == "2022-11-11T00:00:00"
    assert convert_excel_date("foo") is None
    assert convert_excel_date(0) is None
    assert convert_excel_date(1) is None
    assert convert_excel_date(3_999) is None
    assert convert_excel_date(100_001) is None
    assert convert_excel_date(None) is None


def test_parse_xls_sheet(vcontext: Context):
    book = xlrd.open_workbook(XLS_BOOK.as_posix())
    sheet = book.sheet_by_name("basic")
    rows = list(parse_xls_sheet(vcontext, sheet))
    assert len(rows) == 1, rows
    assert rows[0] == {
        "numeric": "1",
        "text": "Hello, World!",
        "date": "2023-07-26",
        "numeric_url": "http://example.com/1",
        "text_url": "http://example.com/hello",
    }


def test_parse_xls_sheet_split_header(vcontext: Context):
    book = xlrd.open_workbook(XLS_BOOK.as_posix())
    sheet = book.sheet_by_name("split headers")
    rows = list(parse_xls_sheet(vcontext, sheet, skiprows=1, join_header_rows=1))
    assert len(rows) == 1, rows
    assert rows[0] == {
        "a": "aa",
        "thing_b": "bb",
        "thing_c": "cc",
    }


def test_parse_xlsx_sheet_openpyxl(vcontext: Context):
    book = load_workbook(XLSX_BOOK.as_posix())
    sheet = book.active
    rows = list(parse_xlsx_sheet_openpyxl(vcontext, sheet, extract_links=True))
    assert len(rows) == 1
    assert rows[0] == {
        "column_0": None,
        "numeric": "1",
        "text": "Hello, World!",
        "date": "2023-07-26",
        "numeric_url": "http://example.com/1",
        "text_url": "http://example.com/hello",
        "column_4": "blank_header_value",
    }


def test_parse_xlsx_sheet(vcontext: Context):
    sheet = CalamineWorkbook.from_path(XLSX_BOOK).get_sheet_by_index(0)
    rows = list(parse_xlsx_sheet(vcontext, sheet))
    assert rows == [
        {
            "column_0": None,
            "numeric": "1",
            "date": "2023-07-26",
            "text": "Hello, World!",
            "column_4": "blank_header_value",
        }
    ]


def test_parse_xlsx_sheet_skiprows(vcontext: Context, tmp_path: Path):
    book = Workbook()
    sheet = book.active
    sheet["B3"] = "Name"
    sheet["C3"] = "Count"
    sheet["D3"] = "Listed"
    sheet["B4"] = "a"
    sheet["C4"] = 2
    sheet["D4"] = datetime(2020, 1, 2, 3, 4)
    sheet["B6"] = "b"
    sheet["C6"] = 2.5
    path = tmp_path / "skiprows.xlsx"
    book.save(path)

    sheet = CalamineWorkbook.from_path(path).get_sheet_by_index(0)
    rows = list(parse_xlsx_sheet(vcontext, sheet, skiprows=2))
    assert rows == [
        {"column_0": None, "name": "a", "count": "2", "listed": "2020-01-02"},
        {"column_0": None, "name": "b", "count": "2.5", "listed": None},
    ]


def test_parse_xlsx_sheet_links(vcontext: Context, tmp_path: Path):
    book = Workbook()
    sheet = book.active
    sheet.append(["Name", "Reason"])
    sheet.append(["a", "first"])
    sheet.append(["b", "second"])
    sheet.append(["c", "third"])
    sheet["A1"].hyperlink = "https://example.com/header"
    sheet["A2"].hyperlink = "https://example.com/a"
    sheet["B2"].hyperlink = "https://example.com/a-reason"
    sheet["B3"].hyperlink = "https://example.com/b-reason"
    sheet["A4"].hyperlink = Hyperlink(ref="A4", location="Sheet!A1")
    path = tmp_path / "links.xlsx"
    book.save(path)

    workbook = CalamineWorkbook.from_path(path)
    sheet = workbook.get_sheet_by_index(0, load_hyperlinks=True)
    rows = list(parse_xlsx_sheet(vcontext, sheet, extract_links=True))
    assert rows == [
        {
            "name": "a",
            "reason": "first",
            "name_url": "https://example.com/a",
            "reason_url": "https://example.com/a-reason",
        },
        {"name": "b", "reason": "second", "reason_url": "https://example.com/b-reason"},
        {"name": "c", "reason": "third"},
    ]

    rows = list(parse_xlsx_sheet(vcontext, sheet))
    assert rows[0] == {"name": "a", "reason": "first"}


def test_parse_xlsx_sheet_links_not_loaded(vcontext: Context):
    sheet = CalamineWorkbook.from_path(XLSX_BOOK).get_sheet_by_index(0)
    with pytest.raises(HyperlinksNotLoaded):
        list(parse_xlsx_sheet(vcontext, sheet, extract_links=True))


def test_parse_xlsx_sheet_duplicate_headers(vcontext: Context, tmp_path: Path):
    book = Workbook()
    sheet = book.active
    sheet.append(["Name", "Name", "DOB"])
    sheet.append(["original", "latin", "1970"])
    path = tmp_path / "duplicates.xlsx"
    book.save(path)

    sheet = CalamineWorkbook.from_path(path).get_sheet_by_index(0)
    with pytest.raises(AssertionError, match="Duplicate headers"):
        list(parse_xlsx_sheet(vcontext, sheet))


def test_parse_xlsx_sheet_explicit_headers(vcontext: Context, tmp_path: Path):
    book = Workbook()
    sheet = book.active
    sheet["A1"] = "Title"
    sheet.append(["Name", "Date", "Source", "Date", "Source"])
    sheet.append(["a", datetime(2020, 1, 2), "HHS", datetime(2021, 3, 4), "OIG"])
    sheet.append([])
    sheet.append(["b", datetime(2019, 5, 6), "HHS"])
    path = tmp_path / "explicit.xlsx"
    book.save(path)

    sheet = CalamineWorkbook.from_path(path).get_sheet_by_index(0)
    headers = ["Name", "date1", "source1", "date2", "source2"]
    rows = list(parse_xlsx_sheet(vcontext, sheet, skiprows=2, headers=headers))
    assert rows == [
        {
            "Name": "a",
            "date1": "2020-01-02",
            "source1": "HHS",
            "date2": "2021-03-04",
            "source2": "OIG",
        },
        {
            "Name": "b",
            "date1": "2019-05-06",
            "source1": "HHS",
            "date2": None,
            "source2": None,
        },
    ]

    # Without skiprows, the heading rows are data rows.
    rows = list(parse_xlsx_sheet(vcontext, sheet, headers=headers))
    assert rows[0]["Name"] == "Title"
    assert rows[1]["source2"] == "Source"


def test_parse_xlsx_sheet_explicit_headers_duplicate(vcontext: Context, tmp_path: Path):
    book = Workbook()
    book.active.append(["a", "b"])
    path = tmp_path / "duplicates.xlsx"
    book.save(path)

    sheet = CalamineWorkbook.from_path(path).get_sheet_by_index(0)
    with pytest.raises(AssertionError, match="Duplicate headers"):
        list(parse_xlsx_sheet(vcontext, sheet, headers=["name", "name"]))


def test_parse_xlsx_sheet_explicit_headers_extra_value(
    vcontext: Context, tmp_path: Path
):
    book = Workbook()
    sheet = book.active
    sheet.append(["a", "b"])
    sheet.append(["c", "d", "extra"])
    path = tmp_path / "extra.xlsx"
    book.save(path)

    sheet = CalamineWorkbook.from_path(path).get_sheet_by_index(0)
    # Row 1 passes: its cell beyond the keys is empty.
    with pytest.raises(ValueError, match="Row 2 has values beyond the 2 headers"):
        list(parse_xlsx_sheet(vcontext, sheet, headers=["x", "y"]))


def test_parse_xlsx_sheet_explicit_headers_and_lookup(
    vcontext: Context, tmp_path: Path
):
    book = Workbook()
    book.active.append(["a"])
    path = tmp_path / "lookup.xlsx"
    book.save(path)

    sheet = CalamineWorkbook.from_path(path).get_sheet_by_index(0)
    lookup = Lookup("headers", {"options": []})
    with pytest.raises(ValueError, match="not both"):
        list(parse_xlsx_sheet(vcontext, sheet, headers=["x"], header_lookup=lookup))


def test_parse_xls_sheet_duplicate_headers(vcontext: Context):
    # Headers that collide after slugification would silently drop the
    # earlier column's cell ({"name": "latin", "dob": "1970"}).
    book = xlrd.open_workbook(XLS_BOOK.as_posix())
    sheet = book.sheet_by_name("duplicate headers")
    with pytest.raises(AssertionError, match="Duplicate headers"):
        list(parse_xls_sheet(vcontext, sheet))


def test_parse_xlsx_sheet_openpyxl_duplicate_headers(vcontext: Context):
    book = Workbook()
    sheet = book.active
    sheet.append(["Name", "Name", "DOB"])
    sheet.append(["original", "latin", "1970"])
    with pytest.raises(AssertionError, match="Duplicate headers"):
        list(parse_xlsx_sheet_openpyxl(vcontext, sheet))
