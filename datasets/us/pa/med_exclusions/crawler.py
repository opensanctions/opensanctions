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


# The columns that identify one designation: the provider, and the dates and
# status of the preclusion.
DESIGNATION = (
    "NAM_LAST_PROVR",
    "NAM_FIRST_PROVR",
    "NAM_MIDDLE_PROVR",
    "NAM_BUSNS_MP",
    "BeginDate",
    "EndDate",
    "ListDate",
    "Status",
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


def crawl_designation(context: Context, rows: list[dict[str, str]]) -> None:
    """Emit the entities and Sanctions for one designation.

    A provider precluded under several licence numbers files one row per
    licence, and a provider precluded more than once files one row per
    preclusion, so a designation is one or more rows.
    """
    # Hash every row of the designation, in an order that does not depend on
    # the source's, and before any of them is popped: finalize_sanction dates
    # the last change at the source from it.
    checksum = h.record_hash(sorted(rows, key=lambda row: sorted(row.items())))
    # The source issues no designation ID, so key on what defines one. A
    # correction to any of these fields starts a new designation, which is the
    # best this source allows.
    key = "|".join(rows[0][column] for column in DESIGNATION)

    # Identical across the rows of a designation, by construction.
    first = rows[0]
    last_name = first["NAM_LAST_PROVR"]
    business_name = first["NAM_BUSNS_MP"]
    status = first["Status"]
    start_date = first["BeginDate"]
    end_date = first["EndDate"]
    listing_date = first["ListDate"]

    person = None
    company = None
    other = None
    if last_name:
        suffixes = {row["NAM_SUFFIX_PROVR"] for row in rows if row["NAM_SUFFIX_PROVR"]}
        if len(suffixes) > 1:
            context.log.warning(
                "Rows of one designation disagree on the name suffix",
                suffixes=sorted(suffixes),
                key=key,
            )
        person = context.make("Person")
        person.id = context.make_id(
            last_name, first["NAM_FIRST_PROVR"], first["NAM_MIDDLE_PROVR"]
        )
        h.apply_name(
            person,
            first_name=first["NAM_FIRST_PROVR"],
            middle_name=first["NAM_MIDDLE_PROVR"],
            last_name=last_name,
            suffix=max(suffixes, default=None),
        )
        person.add("country", "us")
    if business_name:
        company = context.make("Company")
        company.id = context.make_id(business_name)
        company.add("name", business_name)
        company.add("country", "us")
    if person is None and company is None:
        # A handful of rows carry only the provider's display name. The source
        # does not say whether they are a person or an organisation, so use the
        # least specific matchable schema rather than guessing from the text.
        provider_name = squash_spaces(first["ProviderName"])
        assert provider_name, first
        other = context.make("LegalEntity")
        other.id = context.make_id(provider_name)
        other.add("name", provider_name)
        other.add("country", "us")

    # Everything else may differ between the rows of one designation.
    for row in rows:
        for column in DESIGNATION:
            row.pop(column)
        row.pop("NAM_SUFFIX_PROVR")
        license_number = row.pop("LicenseNumber")
        alias = row.pop("NAM_PROVR_ALT")
        npi = row.pop("IDN_NPI")
        title = row.pop("NAM_TITLE_PROVR")
        fein = row.pop("NBR_FEIN")
        county, state = parse_cao(context, row.pop("CAO"))
        address = h.make_address(context, region=county, state=state, country_code="us")
        for entity in (person, company, other):
            if entity is None:
                continue
            h.apply_address(context, entity, address)
            entity.add("alias", alias)
            entity.add("npiCode", npi)
            entity.add("idNumber", license_number)
        if person is not None:
            person.add("title", title)
        for entity in (company, other):
            if entity is not None:
                entity.add("taxNumber", fein)
        # DTE_CHANGE_LAST is not the designation's modifiedAt: it is a record
        # timestamp the source bumps in batches. Half the list shares ten
        # dates, 377 rows on 2026-09-29 alone, and 666 designations that ended
        # in 2015 or earlier are dated 2026. The checksum above covers the
        # column, so a real amendment that moves it still dates the Sanction.
        # IND_CHGD marks only 23 rows and does not track it either.
        # ProviderName repeats the name columns, with its own typos.
        context.audit_data(row, ignore=["IND_CHGD", "DTE_CHANGE_LAST", "ProviderName"])

    for entity in (person, company, other):
        if entity is None:
            continue
        sanction = h.make_sanction(context, entity, key=key)
        sanction.add("status", status)
        h.apply_date(sanction, "startDate", start_date)
        h.apply_date(sanction, "endDate", end_date)
        h.apply_date(sanction, "listingDate", listing_date)
        h.finalize_sanction(context, sanction, key=key, checksum=checksum)
        # A risk topic applies only while the preclusion is in force.
        if h.is_active(sanction):
            entity.add("topics", "debarment")
        context.emit(entity)
        context.emit(sanction)

    if person is not None and company is not None:
        link = context.make("UnknownLink")
        link.id = context.make_id(company.id, person.id)
        link.add("object", company)
        link.add("subject", person)
        context.emit(link)


def adopt_named_rows(context: Context, rows: list[dict[str, str]]) -> None:
    """Give rows that arrive without the name columns the designation they belong to.

    Most of them repeat a provider the source also files properly, adding only
    an alias or a spelling of the county. Copying the designation of that row
    merges them into it, instead of dropping them or inventing a second
    entity. Rows left alone are emitted on their own by `crawl_designation`.
    """
    named: dict[str, list[dict[str, str]]] = {}
    for row in rows:
        if row["NAM_LAST_PROVR"] or row["NAM_BUSNS_MP"]:
            provider = squash_spaces(row["ProviderName"]).lower()
            named.setdefault(provider, []).append(row)

    for row in rows:
        if row["NAM_LAST_PROVR"] or row["NAM_BUSNS_MP"]:
            continue
        twins = named.get(squash_spaces(row["ProviderName"]).lower(), [])
        if not twins:
            continue
        designations = {tuple(twin[column] for column in DESIGNATION) for twin in twins}
        if len(designations) > 1:
            context.log.warning(
                "Row without names matches a provider designated several times",
                provider=row["ProviderName"],
            )
            continue
        twin = twins[0]
        conflicts = {c: row[c] for c in DESIGNATION if row[c] and row[c] != twin[c]}
        if conflicts:
            context.log.warning(
                "Row without names contradicts the provider it matches",
                provider=row["ProviderName"],
                conflicts=conflicts,
            )
            continue
        for column in DESIGNATION:
            row[column] = twin[column]


def crawl(context: Context) -> None:
    path = context.fetch_resource("list.csv", context.data_url)
    context.export_resource(path, CSV, title=context.SOURCE_TITLE)

    with open(path) as fh:
        rows = list(csv.DictReader(fh))
    adopt_named_rows(context, rows)

    designations: dict[tuple[str, ...], list[dict[str, str]]] = {}
    for row in rows:
        key = tuple(row[column] for column in DESIGNATION)
        designations.setdefault(key, []).append(row)
    for group in designations.values():
        crawl_designation(context, group)
