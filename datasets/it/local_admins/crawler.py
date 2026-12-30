import csv
import io
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from enum import Enum, auto
from pathlib import Path

from datapatch import Result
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


# Current office-holders, one file per tier of government.
CURRENT_FILES = {
    "ammreg.csv": Tier.REGION,
    "ammmetropolitani.csv": Tier.METRO,
    "ammprov.csv": Tier.PROVINCE,
    "ammcom.csv": Tier.MUNICIPALITY,
}
SNAPSHOT_TIERS = {
    "regioni": Tier.REGION,
    "province": Tier.PROVINCE,
    "comuni": Tier.MUNICIPALITY,
}
# The ministry publishes year-end snapshots back to 1986.
# A shorter range means the listing has changed shape.
FIRST_SNAPSHOT_YEAR = 1986


@dataclass(frozen=True, slots=True)
class Holder:
    """The person details on the row that first lists a mandate. Kept as given, and
    added to the person each time one of their mandates is emitted, so a person's
    details are the union over the rows that first list their emitted mandates."""

    id: str
    first_name: str
    last_name: str
    birth_date: str
    birth_place: str
    title: str | None
    education: str
    profession: str
    lists: str


@dataclass(slots=True)
class Mandate:
    """What the sources say about one mandate (person, position, start date). Sources
    are numbered newest first: 0 is the current files, then the snapshots."""

    holder: Holder
    position: Entity
    categorisation: PositionCategorisation
    start_date: str | None
    election_date: str | None
    citizenship: bool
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
    offices: dict[tuple[Tier, str], Result | None] = field(default_factory=dict)
    # The reference date (ISO) of each source, newest first.
    source_dates: list[str] = field(default_factory=list)
    # Every mandate the sources list, by (person, position, start date).
    mandates: dict[tuple[str | None, ...], Mandate] = field(default_factory=dict)
    # (person, position) keys of the open mandates in the current files, with the
    # earliest start date (ISO) they give, or None if one is listed without a start
    # date: the current files give no dates for presiding and deputy roles.
    held_now: dict[tuple[str | None, ...], str | None] = field(default_factory=dict)
    # Jurisdiction labels, by (tier, codes) and by (tier, region code, name): the
    # label from the newest source listing the jurisdiction.
    areas: dict[tuple[Tier | str, ...], str] = field(default_factory=dict)
    # Each person's gender, or None where their rows disagree (data-entry flips).
    genders: dict[str, str | None] = field(default_factory=dict)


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
    context: Context, state: State, tier: Tier, area: str, office: str
) -> tuple[Entity, PositionCategorisation, bool, bool] | None:
    """The PEP position for an office in a jurisdiction, whether its holders are
    appointed rather than elected, and whether the office is reserved to Italian
    citizens. None for roles that are not PEP positions."""
    key = (tier, office)
    if key not in state.offices:
        match tier:
            case Tier.REGION:
                lookup = "region_positions"
            case Tier.METRO:
                lookup = "metro_positions"
            case Tier.PROVINCE:
                lookup = "province_positions"
            case Tier.MUNICIPALITY:
                lookup = "municipality_positions"
        state.offices[key] = context.lookup(lookup, office, warn_unmatched=True)
    res = state.offices[key]
    if res is None or res.value is None:
        return None
    name = f"{res.value} of {area}"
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
    tier: Tier,
    row: dict[str, str],
    source: int,
) -> None:
    """Record what one row of the given source says about its mandates."""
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
    by_name: tuple[Tier | str, ...] = (tier, codes[0], name.upper())
    area = state.areas.get(by_code) or state.areas.get(by_name) or label
    state.areas.setdefault(by_code, area)
    state.areas.setdefault(by_name, area)

    last_name = row.pop("last_name")
    first_name = row.pop("first_name")
    birth_date = row.pop("birth_date")
    birth_place = row.pop("birth_place")
    # Commissioners come without a birth date or birthplace, so their ID rests on the
    # name alone: they are prefecture officials who serve one municipality after
    # another, and a jurisdiction-scoped ID would split each of them.
    person_id = context.make_id(last_name, first_name, birth_date, birth_place)
    assert person_id is not None
    gender = row.pop("gender")
    if gender != "" and state.genders.setdefault(person_id, gender) != gender:
        state.genders[person_id] = None

    # Since 2023, a presiding or deputy role is given on the row of the holder's seat;
    # before, it had a row of its own.
    assignment = row.pop("assignment", "")
    # As ISO, so that mandates compare their dates as strings. The current files have
    # no end dates.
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

    # (position, categorisation, start date, end date, election date, citizenship)
    tenures: list[
        tuple[Entity, PositionCategorisation, str | None, str | None, str | None, bool]
    ] = []
    election_date = row.pop("election_date") or None
    found = get_position(context, state, tier, area, row.pop("office"))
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

    # Sources are read newest first, so the first row to list a mandate is from the
    # newest source listing it, and so is the first to list it as open.
    holder: Holder | None = None
    for position, categorisation, start, end, election, citizenship in tenures:
        assert position.id is not None
        key = (person_id, position.id, start)
        mandate = state.mandates.get(key)
        if mandate is None:
            if holder is None:
                holder = Holder(
                    id=person_id,
                    first_name=first_name,
                    last_name=last_name,
                    birth_date=birth_date,
                    birth_place=birth_place,
                    # Only in snapshots up to 2022.
                    title=row.pop("academic_title", None),
                    education=row.pop("education"),
                    profession=row.pop("profession"),
                    lists=row.pop("lists"),
                )
            mandate = state.mandates[key] = Mandate(
                holder=holder,
                position=position,
                categorisation=categorisation,
                start_date=start,
                election_date=election,
                citizenship=citizenship,
                seen=source,
            )
        if end is None:
            if mandate.open is None:
                mandate.open = source
            if source == 0:
                held_key = (person_id, position.id)
                if held_key not in state.held_now:
                    state.held_now[held_key] = start
                else:
                    earliest = state.held_now[held_key]
                    if earliest is not None and (start is None or start < earliest):
                        state.held_now[held_key] = start
        elif mandate.end_date is None or end > mandate.end_date:
            mandate.end_date = end
    if holder is None:
        # No PEP position on the row, or a newer row listed each of its mandates.
        return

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


def emit_mandate(context: Context, state: State, mandate: Mandate) -> None:
    """Emit a mandate from all the sources say about it, with its holder."""
    position = mandate.position
    holder = mandate.holder
    start = mandate.start_date
    end = mandate.end_date
    # A source dated after the end date still lists the mandate as open: a council
    # reinstated after its dissolution (REINTEGRAZIONE). A snapshot extracted before
    # the end date was recorded is not such a source.
    if end is not None and mandate.open is not None:
        if state.source_dates[mandate.open] > end:
            end = None
    if start is not None and end is not None and end < start:
        # A data-entry slip, e.g. the acting deputy mayor of Vigo di Cadore, 10/02/2026
        # to 09/02/2026: the end date can't be trusted.
        context.log.info(
            "End date before start date",
            person=holder.id,
            position=position.id,
            start=start,
            end=end,
        )
        end = None
    status: OccupancyStatus | None = None
    if end is not None and mandate.seen > 0 and end > state.source_dates[0]:
        # The current files are the complete roster, so a mandate they do not list
        # cannot still be held, whatever end date a snapshot gives.
        context.log.warning(
            "Mandate missing from the current files ends after them",
            person=holder.id,
            position=position.id,
            start=start,
            end=end,
        )
        status = OccupancyStatus.ENDED
    if end is None and mandate.seen > 0:
        held_key = (holder.id, position.id)
        if held_key in state.held_now:
            current_start = state.held_now[held_key]
            if current_start is None:
                # Undated in the current files (presiding and deputy roles): the term
                # the newest snapshot lists is that same one. Older ones are earlier
                # terms.
                if mandate.seen == 1:
                    return
            # The open mandate the current files list, with another start date (a
            # re-election the current files do not record yet, or a correction). An
            # earlier term ended before the current one began.
            elif start is None or start >= current_start:
                return
        # The current files are the complete roster, so an open mandate they do not
        # list has ended, at some point before the next source omitting it. An
        # explicit status skips make_occupancy's after-office check, so apply it here
        # from that source's date. It also skips the death and age checks, which is
        # fine: the source gives no death dates.
        after_office = get_after_office(mandate.categorisation.topics)
        cutoff = (settings.RUN_TIME - after_office).date().isoformat()
        if state.source_dates[mandate.seen - 1] < cutoff:
            return
        status = OccupancyStatus.ENDED

    person = context.make("Person")
    person.id = holder.id
    h.apply_name(person, first_name=holder.first_name, last_name=holder.last_name)
    h.apply_date(person, "birthDate", holder.birth_date)
    person.add("birthPlace", holder.birth_place)
    person.add("gender", state.genders.get(holder.id))
    person.add("title", holder.title)
    person.add("education", holder.education)
    person.add("profession", holder.profession)
    for party in holder.lists.split("|"):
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
    # Citizenship only for the offices reserved to Italian citizens (`citizenship` in
    # the position lookups): EU citizens can sit on municipal councils and executives.
    if mandate.citizenship:
        person.add("citizenship", "it")

    occupancy = h.make_occupancy(
        context,
        person,
        position,
        start_date=start,
        end_date=end,
        election_date=mandate.election_date,
        categorisation=mandate.categorisation,
        status=status,
    )
    if occupancy is None:
        return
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
    for file_name, tier in CURRENT_FILES.items():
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
    """Year-end snapshot pages, by year, from the paginated open-data listing."""
    pages: dict[int, str] = {}
    for page in range(10):
        doc = context.fetch_html(
            # The open-data listing the registry page sits under.
            context.data_url.rsplit("/", 1)[0],
            params={"f[0]": "node:field_argomento:180", "page": page},
            absolute_links=True,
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
    current, updated = incumbent_files(context)
    state.source_dates.append(updated)
    sources: list[tuple[dict[Tier, Path], set[str]]] = [(current, set())]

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
    for source, (files, metro) in enumerate(sources):
        for tier, path in files.items():
            rows = 0
            # The current files start with a title and an update date.
            for row in read_rows(context, path, titles=2 if source == 0 else 0):
                rows += 1
                if tier == Tier.PROVINCE and row["province_code"] in metro:
                    row_tier = Tier.METRO
                else:
                    row_tier = tier
                crawl_row(context, state, row_tier, row, source)
            assert source == 0 or rows > 0, path.name
    for mandate in state.mandates.values():
        emit_mandate(context, state, mandate)
