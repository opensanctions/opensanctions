"""Data cleaning and entity generation helpers.

This module contains a number of functions that are useful for parsing
real-world data (like XML, CSV, date formats) and converting it into
FollowTheMoney entity structures. Factory methods are provided for
handling common entity patterns as a way to reduce boilerplate code
and improve consistency across datasets.

A typical use might look like this:

```python
from zavod import Context
from zavod import helpers as h

def crawl(context: Context) -> None:
    # ... fetch some data
    for row in data:
        entity = context.make("Person")
        entity.id = context.make_id(row.get("id"))
        # Using the helper guarantees a consistent handling of the
        # attributes, and in this case will also automatically
        # generate a full name for the entity:
        h.apply_name(
            entity,
            first_name=row.get("first_name"),
            patronymic=row.get("patronymic"),
            last_name=row.get("last_name"),
            title=row.get("title"),
        )
        context.emit(entity)
```

Any data wrangling code that is repeated in three or more crawlers should
be considered for inclusion in the helper library.
"""

from zavod.extract.names.clean import Names
from zavod.helpers.addresses import (
    apply_address,
    copy_address,
    format_address,
    make_address,
    postcode_pobox,
)
from zavod.helpers.articles import make_article, make_documentation
from zavod.helpers.change import (
    assert_dom_hash,
    assert_file_hash,
    assert_html_url_hash,
    assert_url_hash,
    record_hash,
)
from zavod.helpers.crypto import extract_cryptos
from zavod.helpers.dates import (
    TWO_DIGIT_BIRTH_YEAR_BASE,
    apply_date,
    apply_dates,
    backdate,
    extract_date,
    extract_years,
    parse_formats,
    replace_months,
    within_max_age,
)
from zavod.helpers.excel import (
    convert_excel_cell,
    convert_excel_date,
    parse_xls_sheet,
    parse_xlsx_sheet,
    parse_xlsx_sheet_openpyxl,
)
from zavod.helpers.html import (
    cells_to_str,
    element_text,
    element_text_hash,
    links_to_dict,
    parse_html_table,
    split_html_newline_tags,
    xpath_element,
    xpath_elements,
    xpath_string,
    xpath_strings,
)
from zavod.helpers.identification import make_identification
from zavod.helpers.names import (
    apply_name,
    apply_reviewed_name_string,
    apply_reviewed_names,
    check_name_regularity,
    check_names_regularity,
    clean_names,
    is_name_irregular,
    make_name,
    review_names,
    split_comma_names,
    strip_name_titles,
)
from zavod.helpers.numbers import apply_number
from zavod.helpers.observations import observe_content, observe_item
from zavod.helpers.pdf import make_pdf_page_images, parse_pdf_table
from zavod.helpers.positions import earliest_term_start, make_occupancy, make_position
from zavod.helpers.sanctions import (
    finalize_sanction,
    is_active,
    lookup_sanction_program_key,
    make_risk,
    make_sanction,
)
from zavod.helpers.securities import make_security
from zavod.helpers.text import clean_note, is_empty, multi_split, remove_bracketed
from zavod.helpers.vessels import make_org_imo_id, make_vessel_imo_id
from zavod.helpers.wikidata import deref_wikidata_id
from zavod.helpers.xml import remove_namespace, xml_node_hash, xml_node_sorted_hash

__all__ = [
    "TWO_DIGIT_BIRTH_YEAR_BASE",
    "Names",
    "apply_address",
    "apply_date",
    "apply_dates",
    "apply_name",
    "apply_number",
    "apply_reviewed_name_string",
    "apply_reviewed_names",
    "assert_dom_hash",
    "assert_file_hash",
    "assert_html_url_hash",
    "assert_url_hash",
    "backdate",
    "cells_to_str",
    "check_name_regularity",
    "check_names_regularity",
    "clean_names",
    "clean_note",
    "convert_excel_cell",
    "convert_excel_date",
    "copy_address",
    "deref_wikidata_id",
    "earliest_term_start",
    "element_text",
    "element_text_hash",
    "extract_cryptos",
    "extract_date",
    "extract_years",
    "finalize_sanction",
    "format_address",
    "is_active",
    "is_empty",
    "is_name_irregular",
    "links_to_dict",
    "lookup_sanction_program_key",
    "make_address",
    "make_article",
    "make_documentation",
    "make_identification",
    "make_name",
    "make_occupancy",
    "make_org_imo_id",
    "make_pdf_page_images",
    "make_position",
    "make_risk",
    "make_sanction",
    "make_security",
    "make_vessel_imo_id",
    "multi_split",
    "observe_content",
    "observe_item",
    "parse_formats",
    "parse_html_table",
    "parse_pdf_table",
    "parse_xls_sheet",
    "parse_xlsx_sheet",
    "parse_xlsx_sheet_openpyxl",
    "postcode_pobox",
    "record_hash",
    "remove_bracketed",
    "remove_namespace",
    "replace_months",
    "review_names",
    "split_comma_names",
    "split_html_newline_tags",
    "strip_name_titles",
    "within_max_age",
    "xml_node_hash",
    "xml_node_sorted_hash",
    "xpath_element",
    "xpath_elements",
    "xpath_string",
    "xpath_strings",
]
