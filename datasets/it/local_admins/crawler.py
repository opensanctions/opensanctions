import csv
import hashlib
import io
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

from datapatch import Result
from rigour.mime.types import CSV

from zavod import Context, Entity
from zavod import helpers as h
from zavod import settings
from zavod.stateful.positions import (
    OccupancyStatus,
    PositionCategorisation,
    categorise,
    get_after_office,
)

# Current office-holders, one file per tier of government.
CURRENT_FILES = {
    "ammreg.csv": "regione",
    "ammmetropolitani.csv": "metro",
    "ammprov.csv": "provincia",
    "ammcom.csv": "comune",
}
SNAPSHOT_TIERS = {"regioni": "regione", "province": "provincia", "comuni": "comune"}
# The ministry publishes year-end snapshots back to 1986. A fact about the past: a
# shorter range means the listing has changed shape.
FIRST_SNAPSHOT_YEAR = 1986
# The current files are refreshed every few months.
MAX_CURRENT_AGE_DAYS = 180


@dataclass(slots=True)
class Mandate:
    """What the sources say about one mandate (person, position, start date). Sources
    are numbered newest first: 0 is the current files, then the snapshots."""

    seen: int
    """The newest source listing the mandate."""
    open: int | None = None
    """The newest source listing the mandate without an end date."""
    end_date: str | None = None
    """The latest end date any source gives."""


@dataclass
class State:
    positions: dict[tuple[str, str], tuple[Entity, PositionCategorisation]] = field(
        default_factory=dict
    )
    offices: dict[str, Result | None] = field(default_factory=dict)
    emitted_positions: set[str] = field(default_factory=set)
    # The reference date (ISO) of each source, newest first.
    source_dates: list[str] = field(default_factory=list)
    # Mandates not emitted yet.
    mandates: dict[bytes, Mandate] = field(default_factory=dict)
    # (person, position) keys of the open mandates in the current files, with the
    # earliest start date (ISO) they give, or None if one is listed without a start
    # date: the current files give no dates for presiding and deputy roles.
    held_now: dict[bytes, str | None] = field(default_factory=dict)


def tenure_key(*parts: str | None) -> bytes:
    return hashlib.sha1("|".join(p or "" for p in parts).encode("utf-8")).digest()


def iso_date(value: str) -> str:
    match = re.fullmatch(r"(\d\d)/(\d\d)/(\d{4})", value)
    assert match is not None, value
    return f"{match.group(3)}-{match.group(2)}-{match.group(1)}"


def read_rows(context: Context, path: Path, titles: int) -> Iterator[dict[str, str]]:
    # The current files and snapshots from 2023 on are UTF-8; older snapshots are
    # Windows-1252, whose accented letters are not valid UTF-8.
    with open(path, "rb") as fh:
        data = fh.read()
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        text = data.decode("cp1252")
    # newline="": ammcom.csv mixes CR and LF line endings.
    reader = csv.reader(io.StringIO(text, newline=""), delimiter=";")
    for _ in range(titles):
        next(reader)
    header: list[str] = []
    for col in next(reader):
        res = context.lookup("columns", col)
        assert res is not None and res.value is not None, col
        header.append(res.value)
    for cells in reader:
        assert len(cells) == len(header), (path.name, cells)
        yield dict(zip(header, cells))


def get_position(
    context: Context, state: State, tier: str, area: str, office: str
) -> tuple[Entity, PositionCategorisation, bool, bool] | None:
    """The PEP position for an office in a jurisdiction, whether its holders are
    appointed rather than elected, and whether the office is reserved to Italian
    citizens. None for roles that are not PEP positions."""
    key = f"{tier}: {office}"
    if key not in state.offices:
        state.offices[key] = context.lookup("position", key, warn_unmatched=True)
    res = state.offices[key]
    if res is None or res.name is None:
        return None
    name = res.name.format(area=area)
    cached = state.positions.get((name, area))
    if cached is None:
        position = h.make_position(
            context,
            name=name,
            country="it",
            subnational_area=area,
            topics=res.topics,
            lang="eng",
        )
        cached = (position, categorise(context, position))
        state.positions[(name, area)] = cached
    if not cached[1].is_pep:
        return None
    return cached[0], cached[1], res.appointed is True, res.citizenship is True


def crawl_row(
    context: Context,
    state: State,
    tier: str,
    row: dict[str, str],
    source: int,
    emit: bool,
) -> None:
    """Read one row from the given source. With `emit=False`, record what the row says
    about its mandates; otherwise emit the person and every mandate not emitted yet."""
    region_code = row.pop("region_code")
    if tier == "regione":
        codes = [region_code]
        area = row.pop("region").title()
    elif tier in ("provincia", "metro"):
        codes = [region_code, row.pop("province_code")]
        area = row.pop("province").title()
        row.pop("province_abbr")
    else:
        codes = [region_code, row.pop("province_code"), row.pop("municipality_code")]
        # Several municipalities share a name, so the province code disambiguates.
        area = f"{row.pop('municipality').title()} ({row.pop('province_abbr')})"

    last_name = row.pop("last_name")
    first_name = row.pop("first_name")
    birth_date = row.pop("birth_date")
    birth_place = row.pop("birth_place")
    if birth_date != "":
        person_id = context.make_id(last_name, first_name, birth_date, birth_place)
    else:
        # Commissioners come without a birth date (or birthplace): scope their ID to
        # the jurisdiction rather than risk merging namesakes.
        person_id = context.make_id(last_name, first_name, birth_place, *codes)

    election_date = row.pop("election_date") or None
    office = row.pop("office")
    start_date = row.pop("start_date") or None
    # Not in the current files.
    end_date = row.pop("end_date", "") or None
    # Since 2023, a presiding or deputy role is given on the row of the holder's seat;
    # before, it had a row of its own.
    assignment = row.pop("assignment", "")
    assignment_start = row.pop("assignment_start", "") or None
    assignment_end = row.pop("assignment_end", "") or None

    # (position, categorisation, start date, end date, election date, citizenship)
    tenures: list[
        tuple[Entity, PositionCategorisation, str | None, str | None, str | None, bool]
    ] = []
    found = get_position(context, state, tier, area, office)
    if found is not None:
        position, categorisation, appointed, citizenship = found
        election = None if appointed else election_date
        tenures.append(
            (position, categorisation, start_date, end_date, election, citizenship)
        )
    if assignment != "":
        found = get_position(context, state, tier, area, assignment)
        # "Vicesindaco elettivo" is given as both the office and the assignment.
        if found is not None and found[0].id not in [t[0].id for t in tenures]:
            position, categorisation, _, citizenship = found
            tenures.append(
                (
                    position,
                    categorisation,
                    assignment_start,
                    assignment_end,
                    None,
                    citizenship,
                )
            )

    if not emit:
        # Sources are read newest first, so the first one to list a mandate is the
        # newest, and so is the first to list it as open.
        for position, _, start, end, _, _ in tenures:
            key = tenure_key(person_id, position.id, start)
            mandate = state.mandates.get(key)
            if mandate is None:
                mandate = state.mandates[key] = Mandate(seen=source)
            if end is None:
                if mandate.open is None:
                    mandate.open = source
                if source == 0:
                    held_key = tenure_key(person_id, position.id)
                    held_start = None if start is None else iso_date(start)
                    if held_key not in state.held_now:
                        state.held_now[held_key] = held_start
                    else:
                        earliest = state.held_now[held_key]
                        if earliest is not None and (
                            held_start is None or held_start < earliest
                        ):
                            state.held_now[held_key] = held_start
            elif mandate.end_date is None or iso_date(end) > iso_date(mandate.end_date):
                mandate.end_date = end
        return

    pending: list[
        tuple[
            Entity,
            PositionCategorisation,
            str | None,
            str | None,
            str | None,
            OccupancyStatus | None,
            bool,
        ]
    ] = []
    for position, categorisation, start, _, election, citizenship in tenures:
        mandate = state.mandates.pop(tenure_key(person_id, position.id, start), None)
        if mandate is None:
            # Emitted from a newer source or an earlier row.
            continue
        end = mandate.end_date
        # A source dated after the end date still lists the mandate as open: a council
        # reinstated after its dissolution (REINTEGRAZIONE). A snapshot extracted
        # before the end date was recorded is not such a source.
        if (
            end is not None
            and mandate.open is not None
            and state.source_dates[mandate.open] > iso_date(end)
        ):
            end = None
        status: OccupancyStatus | None = None
        if (
            end is not None
            and mandate.seen > 0
            and iso_date(end) > state.source_dates[0]
        ):
            # The current files are the complete roster, so a mandate they do not list
            # cannot still be held, whatever end date a snapshot gives.
            context.log.warning(
                "Mandate missing from the current files ends after them",
                person=person_id,
                position=position.id,
                start=start,
                end=end,
            )
            status = OccupancyStatus.ENDED
        if end is None and mandate.seen > 0:
            held_key = tenure_key(person_id, position.id)
            if held_key in state.held_now:
                current_start = state.held_now[held_key]
                # The open mandate the current files list, undated or with another
                # start date (a re-election the current files do not record yet, or
                # a correction). An earlier term ended before the current one began.
                if (
                    current_start is None
                    or start is None
                    or iso_date(start) >= current_start
                ):
                    continue
            # The current files are the complete roster, so an open mandate they do
            # not list has ended, at some point before the next source omitting it.
            # An explicit status skips make_occupancy's after-office check, so apply
            # it here from that source's date. It also skips the death and age checks,
            # which is fine: the source gives no death dates.
            after_office = get_after_office(categorisation.topics)
            cutoff = (settings.RUN_TIME - after_office).date().isoformat()
            if state.source_dates[mandate.seen - 1] < cutoff:
                continue
            status = OccupancyStatus.ENDED
        pending.append(
            (position, categorisation, start, end, election, status, citizenship)
        )

    gender = row.pop("gender")
    # Only in snapshots up to 2022.
    academic_title = row.pop("academic_title", None)
    education = row.pop("education")
    profession = row.pop("profession")
    lists = row.pop("lists")
    context.audit_data(
        row,
        ignore=[
            "istat_code",
            "population",
            "electoral_system",
            # ORDINARIA, SCIOGLIMENTO (council dissolved), SOSPENSIONE,
            # REINTEGRAZIONE (council reinstated, after which earlier DATA_CESSAZIONE
            # values no longer hold), ...: the state of the administration as a
            # whole. A member's own end shows in DATA_CESSAZIONE.
            "administration_status",
            "head_election_date",
            "runoff_date",
            "seats",
            "seats_filled",
            "assessor_seats",
            "office_level",
            # Reggente/Supplente: acting for an absent mayor or president. The
            # holder's own office is captured from the assignment.
            "function",
            "function_start",
            "function_end",
            # Names of the region and province on municipal and provincial rows;
            # the position is named after the jurisdiction's own name.
            "region",
            "province",
        ],
    )
    if len(pending) == 0:
        return

    # Newest wins: the person's properties come only from rows that emit a mandate not
    # emitted from a newer source, so details from older rows of the same person are
    # dropped.
    person = context.make("Person")
    person.id = person_id
    h.apply_name(person, first_name=first_name, last_name=last_name)
    h.apply_date(person, "birthDate", birth_date)
    person.add("birthPlace", birth_place)
    person.add("gender", gender)
    person.add("title", academic_title)
    person.add("education", education)
    person.add("profession", profession)
    for party in lists.split("|"):
        # Snapshots up to 2022 prefix lists with their kind, typos included; later
        # ones do not.
        party = re.sub(
            r"^(LISTA|LSITA) (CIVICA|CIVIA|COMPOSITA|LOCALE|REGIONALE|AUTONOMISTA)\s*:",
            "",
            party.strip(),
        ).strip()
        res = context.lookup("political", party)
        person.add("political", party if res is None else res.value)
    # Citizenship only for the offices reserved to Italian citizens (`citizenship` in
    # the `position` lookup): EU citizens can sit on municipal councils and executives.
    person.add("country", "it")

    emitted = False
    for position, categorisation, start, end, election, status, citizenship in pending:
        occupancy = h.make_occupancy(
            context,
            person,
            position,
            start_date=start,
            end_date=end,
            election_date=election,
            categorisation=categorisation,
            status=status,
        )
        if occupancy is None:
            continue
        context.emit(occupancy)
        assert position.id is not None
        if position.id not in state.emitted_positions:
            state.emitted_positions.add(position.id)
            context.emit(position)
        if citizenship:
            person.add("citizenship", "it")
        emitted = True
    if emitted:
        context.emit(person)


def fetch_current(context: Context) -> tuple[dict[str, Path], str]:
    """The current files, by tier, and the latest date they were updated."""
    assert context.dataset.url is not None
    doc = context.fetch_html(context.dataset.url, absolute_links=True)
    links = {
        link.rsplit("/", 1)[-1]: link
        for link in h.xpath_strings(doc, ".//a[contains(@href, '/documenti/')]/@href")
    }
    paths: dict[str, Path] = {}
    updated: list[str] = []
    for file_name, tier in CURRENT_FILES.items():
        if file_name not in links:
            raise ValueError(f"Current file not linked: {file_name}")
        path = context.fetch_resource(file_name, links[file_name])
        context.export_resource(path, CSV, title=f"{context.SOURCE_TITLE}: {file_name}")
        with open(path, encoding="utf-8") as fh:
            fh.readline()
            match = re.fullmatch(r'"Aggiornato al (\d\d/\d\d/\d{4})"\s*', fh.readline())
        assert match is not None, file_name
        if not h.within_max_age(context, match.group(1), MAX_CURRENT_AGE_DAYS):
            context.log.warning(
                "Current file has not been updated recently",
                file=file_name,
                updated=match.group(1),
            )
        paths[tier] = path
        updated.append(iso_date(match.group(1)))
    return paths, max(updated)


def discover_snapshots(context: Context) -> dict[int, str]:
    """Year-end snapshot pages, by year, from the paginated open-data listing."""
    pages: dict[int, str] = {}
    for page in range(10):
        doc = context.fetch_html(
            context.data_url, params={"page": page}, absolute_links=True
        )
        found = 0
        for link in h.xpath_strings(doc, ".//a/@href"):
            match = re.search(
                r"/dati-amministratori-locali-in-carica-al-31-dicembre-(\d{4})$", link
            )
            if match is not None:
                pages[int(match.group(1))] = link
                found += 1
        if found == 0:
            break
    else:
        raise RuntimeError("Snapshot listing has more pages than expected")
    years = sorted(pages)
    assert years[0] == FIRST_SNAPSHOT_YEAR, years
    assert years == list(range(years[0], years[-1] + 1)), years
    if years[-1] < settings.RUN_TIME.year - 2:
        context.log.warning("No recent year-end snapshot", latest=years[-1])
    return pages


def snapshot_files(
    context: Context, year: int, url: str
) -> tuple[dict[str, Path], set[str]]:
    """A snapshot's files, by tier, and the province codes it lists a metropolitan
    (deputy) mayor for."""
    doc = context.fetch_html(url, absolute_links=True)
    files: dict[str, Path] = {}
    for link in h.xpath_strings(
        doc, ".//a[contains(@href, '/documenti/storico_')]/@href"
    ):
        match = re.search(
            r"/storico_amministratori_(comuni|province|regioni)_?3112(\d{4})(_0)?\.csv$",
            link,
        )
        assert match is not None, link
        assert int(match.group(2)) == year, link
        files[match.group(1)] = context.fetch_resource(
            f"storico_{match.group(1)}_{year}.csv", link
        )
    assert set(files) == set(SNAPSHOT_TIERS), (year, files)
    metro_offices = {"Sindaco metropolitano", "Vicesindaco metropolitano"}
    metro = {
        row["province_code"]
        for row in read_rows(context, files["province"], titles=0)
        if row["office"] in metro_offices or row.get("assignment") in metro_offices
    }
    return {tier: files[kind] for kind, tier in SNAPSHOT_TIERS.items()}, metro


def crawl(context: Context) -> None:
    state = State()
    current, updated = fetch_current(context)
    state.source_dates.append(updated)
    sources: list[tuple[dict[str, Path], set[str]]] = [(current, set())]

    # Newest first: a skipped year ends the loop.
    for year, url in sorted(discover_snapshots(context).items(), reverse=True):
        if f"{year}-12-31" < h.earliest_term_start(["gov.muni"]):
            context.log.info("Snapshot predates the PEP window; skipping", year=year)
            break
        sources.append(snapshot_files(context, year, url))
        state.source_dates.append(f"{year}-12-31")

    # A snapshot's end dates are as complete as the date it was extracted, and later
    # snapshots were sometimes extracted earlier than older ones. Read every source
    # first, so that each mandate is emitted once from all they say about it.
    for emit in (False, True):
        for source, (files, metro) in enumerate(sources):
            for tier, path in files.items():
                rows = 0
                # The current files start with a title and an update date.
                for row in read_rows(context, path, titles=2 if source == 0 else 0):
                    rows += 1
                    if tier == "provincia" and row["province_code"] in metro:
                        row_tier = "metro"
                    else:
                        row_tier = tier
                    crawl_row(context, state, row_tier, row, source, emit)
                assert source == 0 or rows > 0, path.name
