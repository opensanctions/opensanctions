import csv
import io
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import requests
from followthemoney import model
from followthemoney.exc import InvalidData
from followthemoney.schema import Schema
from zavod.shed.ojeu import cellar
from zavod.shed.ojeu.celex import eur_lex_url, normalize
from zavod.stateful import programs
from zavod.stateful.review import assert_all_accepted

from zavod import Context, Entity, settings
from zavod import helpers as h

REGULATIONS_DIR = Path(__file__).parent / "data" / "regulations"
# The header every op-log file starts with, as data/FORMAT.md fixes it.
HEADER = (
    "op,id,publishedDate,effectiveDate,recordId,programKey,annex,measure,"
    "listingDate,endDate,schema,name,alias,weakAlias,previousName,country,"
    "nationality,jurisdiction,birthDate,birthPlace,position,passportNumber,"
    "gender,appearance,fatherName,motherName,incorporationDate,legalForm,sector,"
    "registrationNumber,taxNumber,idNumber,innCode,ogrnCode,kppCode,okpoCode,"
    "leiCode,swiftBic,ticker,cryptoWallet,imoNumber,mmsi,flag,vesselType,address,"
    "phone,email,website,"
    "notes,related,extra,reason"
).split(",")
# Columns about the designee; the rest are about the designation.
DESIGNEE_COLUMNS = HEADER[HEADER.index("schema") : HEADER.index("reason")]
# Columns holding one value per cell; every other content column is multi-valued.
SINGLE_VALUED = frozenset(
    {
        "op",
        "id",
        "publishedDate",
        "effectiveDate",
        "recordId",
        "programKey",
        "annex",
        "measure",
        "listingDate",
        "endDate",
        "schema",
        "name",
    }
)
REQUIRED = (
    "op",
    "id",
    "publishedDate",
    "effectiveDate",
    "programKey",
    "annex",
    "measure",
)
# Ops that suspend a designation's measure or lift the suspension.
SUSPENSION_OPS = frozenset({"SUS", "RES"})
# The only columns a DEL, SUS or RES fills.
DEL_COLUMNS = frozenset(REQUIRED) | {"recordId", "schema", "name"}
# Values a DEL, SUS or RES carries from the live entry, compared to catch a
# mismatched id.
DEL_CARRIED = ("recordId", "annex", "schema", "name")
SCHEMATA = frozenset(
    {"Person", "Vessel", "Company", "Organization", "Asset", "LegalEntity"}
)
# Designee columns with no column of their own on the entity: free text that
# names another party, or a labelled value no column fits. Both are kept verbatim.
NOTES_COLUMNS = frozenset({"related", "extra"})
# Columns whose FtM property has another name.
PROPERTIES = {"vesselType": "type"}
# A wallet address printed with its chain: the label stays with the value.
WALLET_RE = re.compile(r"^(?P<chain>[A-Z]{2,5}): (?P<address>\S+)$")
# Designee columns holding a free-form source date rather than a plain value.
DATE_COLUMNS = frozenset({"birthDate", "incorporationDate"})
NAME_COLUMNS = ("name", "alias", "weakAlias", "previousName")
# A name whose bracketed tail may be an abbreviation: one group, closing the value.
TRAILING_ABBREVIATION_RE = re.compile(r"^(?P<name>[^()]+?)\s*\((?P<abbr>[^()]+)\)$")
# The scripts an abbreviation is recognised in. Cyrillic short forms are a
# different shape ("АО «Казанский Вертолетный Завод»") and go to review instead.
LATIN_ABBREVIATION_RE = re.compile(r"[A-Za-z0-9 .,&/’'\-]+")

# A designation's key: the same id under several programs or measures is
# several designations of one designee.
Key = tuple[str, str, str]


@dataclass(frozen=True)
class Op:
    """One row of an op-log file, validated, with its position in the file."""

    framework: str
    celex: str
    index: int
    row: dict[str, str]

    @property
    def key(self) -> Key:
        return (self.row["id"], self.row["programKey"], self.row["measure"])

    @property
    def order(self) -> tuple[str, bool, str, str, int]:
        """Replay order: (effectiveDate, publishedDate, CELEX), then file order.

        A SUS or RES applies after the other ops of its effectiveDate, so an
        act can suspend an entry that another act lists the same day.
        """
        row = self.row
        suspension = row["op"] in SUSPENSION_OPS
        return (
            row["effectiveDate"],
            suspension,
            row["publishedDate"],
            self.celex,
            self.index,
        )


@dataclass
class Designation:
    """A live designation: its current row, the ADD that opened its listing
    period, when it was last modified, and the SUS suspending its measure."""

    row: dict[str, str]
    added: Op
    modified_at: str | None = None
    suspended: Op | None = None


def split_cell(value: str) -> list[str]:
    """Decode a multi-valued cell: '; '-separated, CSV-quoted where needed."""
    if value == "":
        return []
    rows = list(csv.reader(io.StringIO(value), delimiter=";", skipinitialspace=True))
    if len(rows) != 1:
        raise ValueError(f"Multi-value cell contains a line break: {value!r}")
    values = rows[0]
    for element in values:
        if element == "" or element != element.strip():
            raise ValueError(f"Empty or untrimmed value in cell: {value!r}")
    if len(set(values)) != len(values):
        raise ValueError(f"Repeated value in cell: {value!r}")
    return values


def check_iso_date(value: str, column: str) -> None:
    if len(value) != 10 or date.fromisoformat(value).isoformat() != value:
        raise ValueError(f"{column} is not an ISO date: {value!r}")


def check_row(framework: str, celex: str, row: dict[str, str]) -> None:
    """Validate one row against data/FORMAT.md; raise on anything it doesn't define."""
    for column, value in row.items():
        if value != value.strip():
            raise ValueError(f"Untrimmed {column}: {value!r}")
        if column not in SINGLE_VALUED:
            split_cell(value)
    for column in REQUIRED:
        if row[column] == "":
            raise ValueError(f"Missing {column}")
    op = row["op"]
    if op not in ("ADD", "MOD", "DEL", "SUS", "RES"):
        raise ValueError(f"Unknown op: {op!r}")
    if op != "ADD" and celex == framework:
        raise ValueError(f"The framework act's own file has a {op}")
    if re.fullmatch(r"[0-9a-f]{40}", row["id"]) is None:
        raise ValueError(f"Malformed id: {row['id']!r}")
    check_iso_date(row["publishedDate"], "publishedDate")
    check_iso_date(row["effectiveDate"], "effectiveDate")
    program = programs.get_program_by_key(row["programKey"])
    if program is None:
        raise ValueError(f"Unknown programKey: {row['programKey']!r}")
    if row["measure"] not in program.measures:
        raise ValueError(
            f"Measure {row['measure']!r} is not one of {row['programKey']}'s"
        )
    if op == "DEL" or op in SUSPENSION_OPS:
        filled = {column for column, value in row.items() if value != ""}
        if filled - DEL_COLUMNS:
            raise ValueError(f"{op} fills {sorted(filled - DEL_COLUMNS)}")
        return
    if row["schema"] not in SCHEMATA:
        raise ValueError(f"Unknown schema: {row['schema']!r}")
    if row["name"] == "":
        raise ValueError(f"{op} without a name")


def read_file(framework: str, path: Path) -> list[Op]:
    """Read and validate one op-log file, the transcription of one act."""
    celex = path.stem
    if normalize(celex) != celex:
        raise ValueError(f"File is not named as a bare CELEX: {path}")
    with open(path, encoding="utf-8", newline="") as infh:
        reader = csv.reader(infh)
        if next(reader, None) != HEADER:
            raise ValueError(f"Unexpected header: {path}")
        lines = list(reader)
    ops: list[Op] = []
    seen_lines: set[tuple[str, ...]] = set()
    seen_keys: set[Key] = set()
    for index, line in enumerate(lines):
        if len(line) != len(HEADER):
            raise ValueError(f"{path}:{index + 2}: expected {len(HEADER)} cells")
        if tuple(line) in seen_lines:
            raise ValueError(f"{path}:{index + 2}: duplicate row")
        seen_lines.add(tuple(line))
        row = dict(zip(HEADER, line))
        try:
            check_row(framework, celex, row)
        except ValueError as exc:
            raise ValueError(f"{path}:{index + 2}: {exc}") from exc
        op = Op(framework=framework, celex=celex, index=index, row=row)
        if op.key in seen_keys:
            raise ValueError(f"{path}:{index + 2}: id repeated under {op.key[1:]}")
        seen_keys.add(op.key)
        if len(ops) > 0 and row["publishedDate"] != ops[0].row["publishedDate"]:
            raise ValueError(f"{path}:{index + 2}: publishedDate differs in file")
        ops.append(op)
    return ops


def replay(context: Context, ops: list[Op]) -> dict[Key, Designation]:
    """Apply a framework's ops in replay order and return what is live today.

    Ops that take effect after today are pending and not applied. A designation
    whose printed endDate has passed has lapsed and is left out. A suspended
    one stays live, carrying the SUS that suspends it.
    """
    live: dict[Key, Designation] = {}
    for op in sorted(ops, key=lambda op: op.order):
        row = op.row
        if row["effectiveDate"] > settings.RUN_DATE:
            context.log.info("Op not yet in effect", celex=op.celex, id=row["id"])
            continue
        current = live.get(op.key)
        if row["op"] == "ADD":
            # An ADD of a deleted key is a relisting: a new listing period.
            if current is not None:
                raise ValueError(f"{op.celex}: ADD of live designation {op.key}")
            live[op.key] = Designation(row=row, added=op)
            continue
        if current is None:
            raise ValueError(f"{op.celex}: {row['op']} of missing designation {op.key}")
        if row["op"] == "MOD":
            # A MOD is the full row after the act, never a diff.
            current.row = row
            current.modified_at = row["publishedDate"]
            continue
        mismatched = [c for c in DEL_CARRIED if row[c] != current.row[c]]
        if mismatched:
            context.log.warning(
                "Row differs from the live entry it targets; check its id against the act",
                celex=op.celex,
                op=row["op"],
                id=row["id"],
                columns=mismatched,
                targeted={c: row[c] for c in mismatched},
                live={c: current.row[c] for c in mismatched},
            )
        if row["op"] == "SUS":
            if current.suspended is not None:
                raise ValueError(f"{op.celex}: SUS of suspended designation {op.key}")
            current.suspended = op
            continue
        if row["op"] == "RES":
            if current.suspended is None:
                raise ValueError(f"{op.celex}: RES of unsuspended designation {op.key}")
            current.suspended = None
            continue
        del live[op.key]
    return {key: d for key, d in live.items() if not is_lapsed(context, d.row)}


def is_lapsed(context: Context, row: dict[str, str]) -> bool:
    """A time-limited designation lapses once its printed endDate has passed."""
    if row["endDate"] == "":
        return False
    (end,) = h.extract_date(context.dataset, row["endDate"], fallback_to_original=False)
    # A partial date ("2027") lapses only once the whole period has passed.
    return end < settings.RUN_DATE[: len(end)]


def split_trailing_abbreviation(value: str) -> tuple[str, str] | None:
    """Break "Really Long Factory Name (RLFN)" into its name and its acronym.

    The acts print an entity's acronym after its name in brackets, and
    transcription keeps the printed wording, so both arrive as one string on one
    property. Returns None unless the bracketed part is confidently an
    abbreviation rather than a disambiguator ("VTB Bank (Belarus)"), an editorial
    note ("(as previously listed)"), or a second name in its own right.
    """
    match = TRAILING_ABBREVIATION_RE.match(value)
    if match is None:
        return None
    name = match.group("name").strip()
    abbr = match.group("abbr").strip()
    if len(name.split()) < 2:
        return None
    if not 2 <= len(abbr) <= 20:
        return None
    if len(abbr) >= len(name) * 0.5:
        return None
    if LATIN_ABBREVIATION_RE.fullmatch(abbr) is None:
        return None
    letters = [char for char in abbr if char.isalpha()]
    if not letters or not letters[0].isupper():
        return None
    # An acronym is mostly capitals ("TsAGI", "VGTRK"); a short form is a piece
    # of the printed name ("Joint Stock Company Metallist Samara (Metallist
    # Samara)"). A place name is neither, which is what keeps the
    # disambiguating "(Kyrgyzstan)", "(Hamburg)" forms whole.
    mostly_capitals = sum(char.isupper() for char in letters) >= len(letters) * 0.5
    if not mostly_capitals and abbr.lower() not in name.lower():
        return None
    return name, abbr


def suggest_abbreviations(entity: Entity, names: h.Names) -> h.Names:
    """Move a printed trailing acronym out of each name value into `abbreviation`.

    Person parentheticals are notes rather than acronyms ("(nom de guerre)",
    "(as previously listed)"), and a schema without the property cannot carry
    the result, so both are returned untouched.
    """
    if entity.schema.is_a("Person") or entity.schema.get("abbreviation") is None:
        return names
    suggested = h.Names()
    for prop, values in names.as_langtexts():
        for value in values:
            split = split_trailing_abbreviation(value.text)
            if split is None:
                suggested.add(prop, value.text, lang=value.lang)
                continue
            name, abbr = split
            suggested.add(prop, name, lang=value.lang)
            suggested.add("abbreviation", abbr, lang=value.lang)
    return suggested


def fit_schema(
    context: Context, entity: Entity, column: str, prop: str, values: list[str]
) -> bool:
    """Cast the designee to the one vocabulary schema carrying `prop`, or warn.

    The op-log records what the source prints without regard to FtM, so a
    LegalEntity row may carry a `kppCode`. Where FtM has one schema in the
    vocabulary that both fits the designee and carries the property, the
    designee becomes that; where none or several do, the values are dropped
    and the warning is the data-consistency signal.
    """
    if entity.schema.get(prop) is not None:
        return True
    found: set[Schema] = set()
    for name in SCHEMATA:
        candidate = model.schemata[name]
        if candidate.get(prop) is None:
            continue
        try:
            found.add(model.common_schema(entity.schema, candidate))
        except InvalidData:
            continue
    targets = [t for t in found if not any(t != o and t.is_a(o) for o in found)]
    if len(targets) != 1:
        context.log.warning(
            "Designee schema cannot carry column; values dropped",
            entity_id=entity.id,
            schema=entity.schema.name,
            column=column,
            values=values,
            candidates=sorted(t.name for t in targets),
        )
        return False
    context.log.info(
        "Cast designee to carry column",
        entity_id=entity.id,
        schema=entity.schema.name,
        target=targets[0].name,
        column=column,
    )
    entity.add_schema(targets[0])
    return True


def emit_wallets(
    context: Context, entity: Entity, values: list[str], topic: str
) -> None:
    """Emit a CryptoWallet held by the designee for each printed address."""
    for value in values:
        match = WALLET_RE.match(value)
        address = value if match is None else match.group("address")
        wallet = context.make("CryptoWallet")
        wallet.id = context.make_id(entity.id, address)
        wallet.add("publicKey", address)
        if match is not None:
            wallet.add("blockchain", match.group("chain"))
        else:
            wallet.add("currency", h.extract_cryptos(address).get(address))
        wallet.add("holder", entity.id)
        wallet.add("topics", topic)
        context.emit(wallet)


def crawl_designee(context: Context, designations: list[Designation]) -> int:
    """Emit one designee with a Sanction for each of its live designations.

    Designee columns borrow FtM property names. A column the row's schema lacks
    casts the designee to the vocabulary schema that carries it, else its values
    are dropped with a warning. Returns the number of export-control designations.
    """
    rows = [designation.row for designation in designations]
    schemata = {row["schema"] for row in rows}
    if len(schemata) != 1:
        raise ValueError(f"Designations of {rows[0]['id']} differ in schema")
    entity = context.make(schemata.pop())
    entity.id = context.make_slug(rows[0]["id"])
    # A designee whose every measure is suspended stays listed but is not
    # sanctioned for now: the EU can lift the suspension without relisting.
    if all(designation.suspended is not None for designation in designations):
        topic = "reg.warn"
    else:
        topic = "sanction"
    entity.add("topics", topic)

    # Values from every live designation, each once, in the order printed.
    values: dict[str, dict[str, None]] = {column: {} for column in DESIGNEE_COLUMNS}
    for row in rows:
        for column in DESIGNEE_COLUMNS:
            if column == "schema":
                continue
            cell = row[column]
            cell_values = [cell] if column == "name" else split_cell(cell)
            values[column].update(dict.fromkeys(cell_values))

    # Transcription only categorises a name where the act prints a label
    # saying so, so the whole name block is reviewed together and a human
    # decides the rest. The crawler proposes one categorisation of its own,
    # the printed acronym. While a review is pending, each string stays on
    # the property the source gave it.
    names = h.Names()
    for column in NAME_COLUMNS:
        for value in values.pop(column):
            names.add(column, value)
    # The proposal is built on top of the standard heuristics, not instead of
    # them: passing `suggested` skips check_names_regularity, which is what
    # applies the yml's name rules.
    is_irregular, regular = h.check_names_regularity(entity, names)
    h.apply_reviewed_names(
        context,
        entity,
        original=names,
        suggested=suggest_abbreviations(entity, regular),
        is_irregular=is_irregular,
    )

    values.pop("schema")
    for column, column_values in values.items():
        if not column_values:
            continue
        if column in NOTES_COLUMNS:
            # FtM has no property for either, so both go to notes as printed.
            entity.add("notes", list(column_values))
            continue
        if column == "cryptoWallet":
            emit_wallets(context, entity, list(column_values), topic)
            continue
        prop = PROPERTIES.get(column, column)
        if not fit_schema(context, entity, column, prop, list(column_values)):
            continue
        if column in DATE_COLUMNS:
            h.apply_dates(entity, prop, column_values)
        else:
            entity.add(prop, list(column_values))

    export_controls = 0
    for designation in designations:
        row = designation.row
        program_key = row["programKey"]
        measure = row["measure"]
        # Annex IV of 833/2014 and Annex V of 765/2006 list end-users under
        # export restrictions rather than an asset freeze.
        if measure == "Export control":
            entity.add("topics", "export.control")
            export_controls += 1
        sanction = h.make_sanction(
            context, entity, key=f"{program_key}-{measure}", program_key=program_key
        )
        sanction.add("provisions", measure)
        if row["recordId"] != "":
            sanction.add("recordId", row["recordId"])
        sanction.add("reason", split_cell(row["reason"]))
        if row["listingDate"] != "":
            h.apply_date(sanction, "listingDate", row["listingDate"])
        else:
            sanction.add("listingDate", designation.added.row["publishedDate"])
        sanction.add("startDate", designation.added.row["effectiveDate"])
        if row["endDate"] != "":
            h.apply_date(sanction, "endDate", row["endDate"])
        if designation.modified_at is not None:
            sanction.add("modifiedAt", designation.modified_at)
        suspension = designation.suspended
        if suspension is not None:
            sanction.add("status", "Suspended")
            sanction.add("modifiedAt", suspension.row["publishedDate"])
            sanction.add("sourceUrl", eur_lex_url(suspension.celex))
        # The framework act, whose consolidated text carries the listing; the
        # acts that listed and amended it are the op-log's provenance.
        source_url = eur_lex_url(designation.added.framework)
        sanction.add("sourceUrl", source_url)
        entity.add("sourceUrl", source_url)
        h.finalize_sanction(context, sanction)
        context.emit(sanction)

    context.emit(entity)
    return export_controls


def check_new_acts(context: Context, filed: dict[str, list[Op]]) -> None:
    """Warn about acts CELLAR relates to a framework that have no op-log file.

    Every related act gets a file, header-only if it changes no designation, so
    a missing file is an act still to transcribe. The query starts at the
    earliest of the frameworks' latest filed publication dates.
    """
    files = {
        framework: {path.stem for path in (REGULATIONS_DIR / framework).glob("*.csv")}
        for framework in filed
    }
    cursors = [
        max(op.row["publishedDate"] for op in ops) for ops in filed.values() if ops
    ]
    client = cellar.CellarClient(context.http, context.cache)
    try:
        # A designation must not wait on a cache: discovery is always fetched fresh.
        acts = client.query_related_acts(
            sorted(filed), date_from=date.fromisoformat(min(cursors)), cache_days=None
        )
    except requests.RequestException as exc:
        # Emission is already complete; a flaky endpoint must not fail the run.
        context.log.warning("Could not list related acts", error=str(exc))
        return
    # CELLAR returns one edge per relation ("amends", "based_on") of an act.
    relations: dict[tuple[str, str], list[str]] = {}
    for act in acts:
        relations.setdefault((act.celex, act.framework_celex), []).append(act.relation)
    for act in {(act.celex, act.framework_celex): act for act in acts}.values():
        if act.celex in files[act.framework_celex]:
            continue
        context.log.warning(
            "Act needs an op-log file; transcribe it per AGENTS.md",
            celex=act.celex,
            framework=act.framework_celex,
            relations=sorted(relations[(act.celex, act.framework_celex)]),
            document_date=act.document_date,
            resource_type=act.resource_type,
            title=act.title,
            url=eur_lex_url(act.celex),
        )


def check_judgments(context: Context, filed: dict[str, list[Op]]) -> None:
    """Warn about court judgments annulling framework acts that nobody has read.

    A judgment is read when it has an op-log file in some framework's directory
    (a `DEL` per designation it ended) or an entry in the dataset's
    `config.reviewed_judgments`, with the reason it ends none. The query finds
    a judgment only through CELLAR's link from it to an annulled act. CELLAR
    adds that link some time after the judgment is delivered, and for some
    judgments never. An appeal to the Court of Justice that delays or undoes
    an annulment leaves the link as it is, so appeals still need a person to
    follow them.
    """
    reviewed = context.dataset.config.get("reviewed_judgments", {})
    if not isinstance(reviewed, dict):
        raise ValueError("config.reviewed_judgments must be a mapping")
    for celex, reason in reviewed.items():
        if normalize(celex) != celex or not celex.startswith("6"):
            raise ValueError(f"Not a judgment CELEX in reviewed_judgments: {celex}")
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError(f"No reason for reviewed judgment: {celex}")
    files = {
        path.stem
        for framework in filed
        for path in (REGULATIONS_DIR / framework).glob("6*.csv")
    }
    if files & reviewed.keys():
        raise ValueError(f"Filed and also reviewed: {sorted(files & reviewed.keys())}")

    client = cellar.CellarClient(context.http, context.cache)
    try:
        judgments = client.query_judgments(sorted(filed), cache_days=None)
    except requests.RequestException as exc:
        # Emission is already complete; a flaky endpoint must not fail the run.
        context.log.warning("Could not list judgments", error=str(exc))
        return
    # A judgment can annul acts of several frameworks; warn once, naming them all.
    unread: dict[str, list[cellar.Judgment]] = {}
    for judgment in judgments:
        if judgment.celex not in files and judgment.celex not in reviewed:
            unread.setdefault(judgment.celex, []).append(judgment)
    for celex, found in unread.items():
        context.log.warning(
            "Judgment needs an op-log file or a reviewed_judgments entry; see the yml notes",
            celex=celex,
            document_date=found[0].document_date,
            frameworks=sorted(j.framework_celex for j in found),
            annulled=sorted({act for j in found for act in j.annulled}),
            procedures=sorted({p for j in found for p in j.procedures}),
            url=eur_lex_url(celex),
        )


def crawl(context: Context) -> None:
    filed: dict[str, list[Op]] = {}
    for framework_dir in sorted(REGULATIONS_DIR.iterdir()):
        framework = framework_dir.name
        if not framework_dir.is_dir() or normalize(framework) != framework:
            raise ValueError(f"Not a framework directory: {framework_dir}")
        paths = sorted(framework_dir.iterdir())
        if any(path.suffix != ".csv" for path in paths):
            raise ValueError(f"Unexpected file in {framework_dir}")
        if framework_dir / f"{framework}.csv" not in paths:
            raise ValueError(f"No file for the framework act: {framework_dir}")
        filed[framework] = [op for path in paths for op in read_file(framework, path)]

    export_controls = 0
    for framework, ops in filed.items():
        live = replay(context, ops)
        by_id: dict[str, list[Designation]] = {}
        for (designation_id, _, _), designation in live.items():
            by_id.setdefault(designation_id, []).append(designation)
        context.log.info(
            "Replayed framework", framework=framework, designations=len(live)
        )
        for designations in by_id.values():
            export_controls += crawl_designee(context, designations)
    # The topic hangs on an exact `measure` string, so a renamed Measure or a
    # re-transcription would silently drop it from ~1,000 listings.
    if export_controls < 900:
        context.log.warning(
            "Export-control designations below the floor; did the 'Export control' measure rows change?",
            count=export_controls,
        )

    # Discovery emits no entity and depends on CELLAR being reachable, so
    # `zavod --debug crawl` skips it and iterating on the CSVs stays fast.
    if settings.DEBUG is False:
        check_new_acts(context, filed)
        check_judgments(context, filed)

    # Warn rather than raise: the dataset keeps publishing the source wording
    # while the name review backlog is worked through.
    assert_all_accepted(context, raise_on_unaccepted=False)
