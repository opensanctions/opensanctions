import csv
import io
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from enum import Enum, auto
from pathlib import Path

from normality import squash_spaces
from rigour.mime.types import CSV

from zavod import Context, Entity, settings
from zavod import helpers as h
from zavod.stateful.positions import (
    OccupancyStatus,
    PositionCategorisation,
    categorise,
    get_after_office,
)


class Tier(Enum):
    """A tier of government. The source gives it only by which file a row is in."""

    REGION = auto()
    METRO = auto()
    PROVINCE = auto()
    MUNICIPALITY = auto()


@dataclass(frozen=True, slots=True)
class CategorisedPosition:
    """What the crawler needs to know about a position to emit its occupancies. Kept in
    `CrawlerState`, because `categorise` queries the database on each call and most
    positions occur on many rows."""

    position: Entity
    categorisation: PositionCategorisation
    appointed: bool
    """Whether its holders are appointed rather than elected."""
    citizenship: bool
    """Whether it is reserved to Italian citizens."""


@dataclass
class CrawlerState:
    # The position for each (tier, area, office), or None for roles that are not PEP
    # positions.
    categorised_positions: dict[tuple[Tier, str, str], CategorisedPosition | None] = (
        field(default_factory=dict)
    )
    # Jurisdiction labels, by (tier, codes) and by (tier, region code, name): the
    # label from the newest source listing the jurisdiction.
    area_labels: dict[tuple[Tier | str, ...], str] = field(default_factory=dict)
    # The occupancies the current files list, by ID, which the snapshots list again. The
    # value is None, or for a role without a start date, the earliest date (ISO) it can
    # have started: the start of the holder's seat, or the end of their last known term.
    current_occupancies: dict[str, str | None] = field(default_factory=dict)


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
        # Squashed: names with doubled spaces would otherwise split a person, and
        # professions carry line breaks.
        yield {col: squash_spaces(cell) for col, cell in zip(header, cells)}


def get_position(
    context: Context, state: CrawlerState, *, tier: Tier, area: str, office: str
) -> CategorisedPosition | None:
    """The PEP position for an office in a jurisdiction, or None for roles that are not
    PEP positions."""
    key = (tier, area, office)
    if key in state.categorised_positions:
        return state.categorised_positions[key]
    state.categorised_positions[key] = None

    match tier:
        case Tier.REGION:
            lookup = "region_positions"
        case Tier.METRO:
            lookup = "metro_positions"
        case Tier.PROVINCE:
            lookup = "province_positions"
        case Tier.MUNICIPALITY:
            lookup = "municipality_positions"
    res = context.lookup(lookup, office, warn_unmatched=True)
    if res is None or res.value is None:
        return None
    position = h.make_position(
        context,
        name=f"{res.value} of {area}",
        country="it",
        subnational_area=area,
        topics=res.topics,
        lang="eng",
    )
    categorisation = categorise(context, position)
    if not categorisation.is_pep:
        return None
    categorised = CategorisedPosition(
        position=position,
        categorisation=categorisation,
        appointed=res.appointed is True,
        citizenship=res.citizenship is True,
    )
    state.categorised_positions[key] = categorised
    return categorised


def crawl_row(
    context: Context,
    state: CrawlerState,
    *,
    tier: Tier,
    row: dict[str, str],
    newer_source_date: str | None,
) -> None:
    """Emit the person on one row of a source, with the offices they hold. See
    `emit_occupancy` for `newer_source_date`."""
    codes = [row.pop("region_code")]
    if tier == Tier.REGION:
        name = row.pop("region")
        label = name.title()
    elif tier in (Tier.PROVINCE, Tier.METRO):
        codes.append(row.pop("province_code"))
        name = row.pop("province")
        label = name.title()
    else:
        codes.extend([row.pop("province_code"), row.pop("municipality_code")])
        name = row.pop("municipality")
        # Several municipalities share a name, so the province code disambiguates.
        label = f"{name.title()} ({row.pop('province_abbr')})"
    # One label per jurisdiction across the sources, or its offices would split into
    # positions under the old and new label, and a current mandate would also show
    # as ended. A renamed municipality (Popoli, now Popoli Terme) keeps its codes; one
    # moved to another province (Sardinia's reorganisations) gets new codes but keeps
    # its name. Sources are read newest first, so either match finds the newest label.
    by_code: tuple[Tier | str, ...] = (tier, *codes)
    by_name: tuple[Tier | str, ...] = (tier, codes[0], name.casefold())
    area = state.area_labels.get(by_code) or state.area_labels.get(by_name) or label
    state.area_labels.setdefault(by_code, area)
    state.area_labels.setdefault(by_name, area)

    last_name = row.pop("last_name")
    first_name = row.pop("first_name")
    birth_date = row.pop("birth_date")
    birth_place = row.pop("birth_place")
    # Commissioners come without a birth date or birthplace, so their ID rests on the
    # name alone: they are prefecture officials who serve one municipality after
    # another, and a jurisdiction-scoped ID would split each of them.
    person_id = context.make_id(last_name, first_name, birth_date, birth_place)

    # Since 2023, a presiding or deputy role is given on the row of the holder's seat;
    # before, it had a row of its own.
    assignment = row.pop("assignment", "")
    # As ISO, so that dates compare as strings. The current files have no end dates.
    start_date, end_date, assignment_start, assignment_end = (
        None
        if value == ""
        else h.extract_date(context.dataset, value, fallback_to_original=False)[0]
        for value in (
            row.pop("start_date"),
            row.pop("end_date", ""),
            row.pop("assignment_start", ""),
            row.pop("assignment_end", ""),
        )
    )

    election_date = row.pop("election_date") or None
    office = get_position(
        context, state, tier=tier, area=area, office=row.pop("office")
    )
    role = None
    if assignment != "":
        role = get_position(context, state, tier=tier, area=area, office=assignment)
    if office is None and role is None:
        return

    person = context.make("Person")
    person.id = person_id
    h.apply_name(person, first_name=first_name, last_name=last_name)
    h.apply_date(person, "birthDate", birth_date)
    person.add("birthPlace", birth_place)
    person.add("gender", row.pop("gender"))
    # Only in snapshots up to 2022.
    person.add("title", row.pop("academic_title", None))
    person.add("education", row.pop("education"))
    person.add("profession", row.pop("profession"))
    for party in row.pop("lists").split("|"):
        # Snapshots up to 2022 prefix lists with their kind, typos included; later
        # ones do not.
        party = re.sub(
            r"^(LISTA|LSITA) (CIVICA|CIVIA|COMPOSITA|LOCALE|REGIONALE|AUTONOMISTA)\s*:",
            "",
            party.strip(),
        ).strip()
        res = context.lookup("political", party)
        person.add("political", party if res is None else res.value)
    person.add("country", "it")

    if office is not None:
        emit_occupancy(
            context,
            state,
            person=person,
            office=office,
            newer_source_date=newer_source_date,
            start=start_date,
            end=end_date,
            election_date=None if office.appointed else election_date,
        )
    # "Vicesindaco elettivo" is given as both the office and the assignment.
    if role is not None and (office is None or role.position.id != office.position.id):
        emit_occupancy(
            context,
            state,
            person=person,
            office=role,
            newer_source_date=newer_source_date,
            start=assignment_start,
            end=assignment_end,
            election_date=None,
            seat_start=start_date,
        )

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
            "province_abbr",
        ],
    )


def emit_occupancy(
    context: Context,
    state: CrawlerState,
    *,
    person: Entity,
    office: CategorisedPosition,
    newer_source_date: str | None,
    start: str | None,
    end: str | None,
    election_date: str | None,
    seat_start: str | None = None,
) -> None:
    """Emit a person's occupancy as a source lists it, unless a snapshot lists one that
    the current files also list. Sources must be passed newest first.

    `newer_source_date` is the reference date (ISO) of the next newer source, or None
    for the current files. `seat_start` is the start date of the seat a role comes with.
    """
    position = office.position
    if start is not None and end is not None and end < start:
        # A data-entry slip, e.g. the acting deputy mayor of Vigo di Cadore, 10/02/2026
        # to 09/02/2026: the end date can't be trusted.
        context.log.info(
            "End date before start date",
            person=person.id,
            position=position.id,
            start=start,
            end=end,
        )
        end = None

    status: OccupancyStatus | None = None
    if newer_source_date is not None and end is None:
        # The current files are the complete roster, so an open occupancy that only a
        # snapshot lists has ended, at some point before the next source omitting it.
        # An explicit status skips make_occupancy's after-office check, so apply it here
        # from that source's date. It also skips the death and age checks, which is
        # fine: the source gives no death dates.
        after_office = get_after_office(office.categorisation.topics)
        cutoff = (settings.RUN_TIME - after_office).date().isoformat()
        if newer_source_date < cutoff:
            return
        status = OccupancyStatus.ENDED

    # Without the end date, unlike the default ID: a snapshot extracted before a mandate
    # ended lists it without one, and must give the same occupancy as the others.
    occupancy_id = context.make_id(person.id, position.id, start)
    undated_id = context.make_id(person.id, position.id)
    assert occupancy_id is not None and undated_id is not None
    earliest_start = state.current_occupancies.get(undated_id)
    if newer_source_date is None:
        state.current_occupancies[occupancy_id] = seat_start if start is None else None
    elif occupancy_id in state.current_occupancies:
        return
    elif start is not None and earliest_start is not None:
        if end is not None:
            state.current_occupancies[undated_id] = max(earliest_start, end)
        elif start >= earliest_start:
            # The term the current files list: add its start date to that occupancy.
            state.current_occupancies[undated_id] = None
            state.current_occupancies[occupancy_id] = None
            occupancy_id = undated_id
            status = OccupancyStatus.CURRENT

    occupancy = h.make_occupancy(
        context,
        person,
        position,
        start_date=start,
        end_date=end,
        election_date=election_date,
        categorisation=office.categorisation,
        status=status,
    )
    if occupancy is None:
        return
    occupancy.id = occupancy_id

    # Citizenship only for the offices reserved to Italian citizens (`citizenship` in
    # the position lookups): EU citizens can sit on municipal councils and executives.
    if office.citizenship:
        person.add("citizenship", "it")
    context.emit(occupancy)
    context.emit(position)
    context.emit(person)


def incumbent_files(context: Context) -> tuple[dict[Tier, Path], str]:
    """The current files, listing today's office-holders, by tier, and the latest date
    they were updated. The year-end snapshots are fetched by `snapshot_files`."""
    doc = context.fetch_html(context.data_url, absolute_links=True)
    links = {
        link.rsplit("/", 1)[-1]: link
        for link in h.xpath_strings(doc, ".//a[contains(@href, '/documenti/')]/@href")
    }
    paths: dict[Tier, Path] = {}
    updated: list[str] = []
    for file_name, tier in (
        ("ammreg.csv", Tier.REGION),
        ("ammmetropolitani.csv", Tier.METRO),
        ("ammprov.csv", Tier.PROVINCE),
        ("ammcom.csv", Tier.MUNICIPALITY),
    ):
        if file_name not in links:
            raise ValueError(f"Current file not linked: {file_name}")
        path = context.fetch_resource(file_name, links[file_name])
        context.export_resource(path, CSV, title=f"{context.SOURCE_TITLE}: {file_name}")
        with open(path, encoding="utf-8") as fh:
            fh.readline()
            match = re.fullmatch(r'"Aggiornato al (\d\d/\d\d/\d{4})"\s*', fh.readline())
        assert match is not None, file_name
        paths[tier] = path
        (iso,) = h.extract_date(
            context.dataset, match.group(1), fallback_to_original=False
        )
        updated.append(iso)
    return paths, max(updated)


def discover_snapshots(context: Context) -> dict[int, str]:
    """Year-end snapshot pages in the PEP window, by year, newest first."""
    # The open-data listing the registry page sits under. It is paginated, newest
    # first, and its first page reaches back beyond the PEP window.
    doc = context.fetch_html(context.data_url.rsplit("/", 1)[0], absolute_links=True)
    first_year = int(h.earliest_term_start(["gov.muni"])[:4])
    pages: dict[int, str] = {}
    for link in h.xpath_strings(doc, ".//a/@href"):
        match = re.search(
            r"/dati-amministratori-locali-in-carica-al-31-dicembre-(\d{4})$", link
        )
        if match is not None and int(match.group(1)) >= first_year:
            pages[int(match.group(1))] = link
    years = sorted(pages, reverse=True)
    # A missing year would leave a gap in the past office-holders.
    assert years and years == list(range(years[0], first_year - 1, -1)), years
    if years[0] < settings.RUN_TIME.year - 2:
        context.log.warning("No recent year-end snapshot", latest=years[0])
    return {year: pages[year] for year in years}


def snapshot_files(
    context: Context, year: int, url: str
) -> tuple[dict[Tier, Path], set[str]]:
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
    metro_offices = {"Sindaco metropolitano", "Vicesindaco metropolitano"}
    metro = {
        row["province_code"]
        for row in read_rows(context, files["province"], titles=0)
        if row["office"] in metro_offices or row.get("assignment") in metro_offices
    }
    paths = {
        Tier.REGION: files["regioni"],
        Tier.PROVINCE: files["province"],
        Tier.MUNICIPALITY: files["comuni"],
    }
    return paths, metro


def crawl(context: Context) -> None:
    state = CrawlerState()
    current, updated = incumbent_files(context)
    # Each source's files and metropolitan provinces, with the reference date (ISO) of
    # the next newer source.
    sources: list[tuple[dict[Tier, Path], set[str], str | None]] = [
        (current, set(), None)
    ]
    newer_source_date = updated
    for year, url in discover_snapshots(context).items():
        files, metro = snapshot_files(context, year, url)
        sources.append((files, metro, newer_source_date))
        newer_source_date = f"{year}-12-31"

    # Newest first: the snapshots are reconciled with the current files.
    for files, metro, newer_date in sources:
        is_snapshot = newer_date is not None
        for tier, path in files.items():
            rows = 0
            # The current files start with a title and an update date.
            for row in read_rows(context, path, titles=0 if is_snapshot else 2):
                rows += 1
                if tier == Tier.PROVINCE and row["province_code"] in metro:
                    row_tier = Tier.METRO
                else:
                    row_tier = tier
                crawl_row(
                    context,
                    state,
                    tier=row_tier,
                    row=row,
                    newer_source_date=newer_date,
                )
            assert not is_snapshot or rows > 0, path.name
