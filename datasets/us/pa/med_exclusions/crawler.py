import csv
import re

from normality import squash_spaces
from rigour.mime.types import CSV
from rigour.territories import get_territory, lookup_territory

from zavod import Context, helpers as h

# The 67 Pennsylvania counties, each of which runs a County Assistance Office.
PA_COUNTIES = {
    county.lower(): county
    for county in """Adams Allegheny Armstrong Beaver Bedford Berks Blair Bradford
    Bucks Butler Cambria Cameron Carbon Centre Chester Clarion Clearfield Clinton
    Columbia Crawford Cumberland Dauphin Delaware Elk Erie Fayette Forest Franklin
    Fulton Greene Huntingdon Indiana Jefferson Juniata Lackawanna Lancaster Lawrence
    Lebanon Lehigh Luzerne Lycoming McKean Mercer Mifflin Monroe Montgomery Montour
    Northampton Northumberland Perry Philadelphia Pike Potter Schuylkill Snyder
    Somerset Sullivan Susquehanna Tioga Union Venango Warren Washington Wayne
    Westmoreland Wyoming York""".split()
}
# Many cells carry the office number or the word "County" after the county name,
# e.g. "Philadelphia (51)" or "Lehigh County".
OFFICE_CODE = re.compile(r"\s*\(\d+\)$")
COUNTY_SUFFIX = re.compile(r"\s+County$", re.I)
# The out-of-area marker and the state after it, e.g. "Out of State (NJ)",
# "Out-of-State  NJ", "OOS (OH)", "Out of State - WV", "Out of Country". The
# source misspells the marker a dozen ways, hence the alternatives.
OUT_OF_AREA = re.compile(
    r"^(?:oos"
    r"|ou[rt](?:[ -]?(?:of|out))?[ -]?(?:state|sate)"
    r"|out(?:[ -]?of)?[ -]?country"
    r")\b[\s.,()-]*(?P<state>[a-z. ]*?)[\s.)]*$",
    re.I,
)


def parse_state(token: str) -> str | None:
    """Resolve a US state written as a code or a name to its two-letter code."""
    token = token.strip(" .")
    if len(token) == 2:
        territory = get_territory(f"us-{token.lower()}")
    else:
        territory = lookup_territory(token)
    if territory is None:
        return None
    # Territories outside the 50 states are coded without the "us-" prefix,
    # e.g. Puerto Rico is "pr".
    return territory.code.removeprefix("us-").upper()


def parse_cao(context: Context, value: str) -> tuple[str | None, str | None]:
    """Split a County Assistance Office cell into a county and a state code.

    The column names the Pennsylvania county administering the case, or marks
    the provider as being outside the state, in which case only the state is
    known. Either part may be missing.
    """
    cao = squash_spaces(value)
    cao = COUNTY_SUFFIX.sub("", OFFICE_CODE.sub("", cao))
    if not cao:
        return None, None

    county = PA_COUNTIES.get(cao.lower())
    if county is not None:
        return county, "PA"

    out_of_area = OUT_OF_AREA.match(cao)
    if out_of_area is not None:
        token = out_of_area.group("state")
        if not token.strip(" ."):
            # "Out of State" with no state named.
            return None, None
        state = parse_state(token)
        if state is not None:
            return None, state

    # Misspelled counties, cells naming two counties, and states written out.
    result = context.lookup("cao", cao)
    if result is None:
        context.log.warning("Cannot parse County Assistance Office", cao=cao)
        return None, None
    county = result.county
    state = result.state
    return county, state


def crawl_item(row: dict[str, str], context: Context) -> None:
    start_date = row.pop("BeginDate")
    end_date = row.pop("EndDate")
    status = row.pop("Status")
    listing_date = row.pop("ListDate")
    license_number = row.pop("LicenseNumber")
    alias = row.pop("NAM_PROVR_ALT")
    npi = row.pop("IDN_NPI")
    title = row.pop("NAM_TITLE_PROVR")

    county, state = parse_cao(context, row.pop("CAO"))
    address = h.make_address(context, region=county, state=state, country_code="us")

    person = None
    company = None

    if last_name := row.pop("NAM_LAST_PROVR"):
        first_name = row.pop("NAM_FIRST_PROVR")
        middle_name = row.pop("NAM_MIDDLE_PROVR")
        suffix = row.pop("NAM_SUFFIX_PROVR")
        person = context.make("Person")
        person.id = context.make_id(last_name, first_name, middle_name)
        h.apply_name(
            person,
            first_name=first_name,
            middle_name=middle_name,
            last_name=last_name,
            suffix=suffix,
        )
        h.apply_address(context, person, address)

        if alias:
            person.add("alias", alias)

        person.add("npiCode", npi)
        person.add("title", title)
        person.add("topics", "debarment")
        if license_number:
            person.add("idNumber", license_number)
        person.add("country", "us")

        sanction = h.make_sanction(context, person)
        sanction.add("status", status)
        h.apply_date(sanction, "startDate", start_date)

        if end_date:
            h.apply_date(sanction, "endDate", end_date)

        if listing_date:
            h.apply_date(sanction, "listingDate", listing_date)

        context.emit(person)
        context.emit(sanction)

    if business_name := row.pop("NAM_BUSNS_MP"):
        company = context.make("Company")
        company.id = context.make_id(business_name)
        company.add("name", business_name)
        company.add("topics", "debarment")
        company.add("taxNumber", row.pop("NBR_FEIN"))
        company.add("npiCode", npi)
        company.add("country", "us")

        h.apply_address(context, company, address)

        if alias:
            company.add("alias", alias)

        if license_number:
            company.add("idNumber", license_number)

        company_sanction = h.make_sanction(context, company)
        company_sanction.add("status", status)
        h.apply_date(company_sanction, "startDate", start_date)

        if end_date:
            h.apply_date(company_sanction, "endDate", end_date)

        if listing_date:
            h.apply_date(company_sanction, "listingDate", listing_date)

        context.emit(company)
        context.emit(company_sanction)

    if person is not None and company is not None:
        link = context.make("UnknownLink")
        link.id = context.make_id(company.id, person.id)
        link.add("object", company)
        link.add("subject", person)
        context.emit(link)

    context.audit_data(row, ignore=["IND_CHGD", "DTE_CHANGE_LAST", "ProviderName"])


def crawl(context: Context) -> None:
    path = context.fetch_resource("list.csv", context.data_url)
    context.export_resource(path, CSV, title=context.SOURCE_TITLE)

    with open(path) as fh:
        for item in csv.DictReader(fh):
            crawl_item(item, context)
