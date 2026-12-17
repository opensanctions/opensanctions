"""Check op-log stacks: against the contract, their acts, and consolidations.

`check` validates a framework's stack — the contract and the replay — and
checks each file whose act has been fetched against the act's text: every
transcribed value must be printed there, except values a MOD or DEL carries
over from its target, and the dates must agree with CELLAR. Errors fail the
run; warnings flag rows to look at again. `compare` checks a replay against
a EUR-Lex consolidation's text.
"""

import difflib
import json
import re
import sys
from dataclasses import dataclass
from datetime import date, timedelta
from typing import get_args

import click
import requests
from rigour.ids.imo import IMO
from zavod.shed.ojeu.cellar import cli_client
from zavod.stateful.programs import Measure, get_program_by_key

from .act import OUT_DIR, fetch_act, obtain_act, published_on
from .common import (
    DEL_COLUMNS,
    MULTI_COLUMNS,
    OPLOG_COLUMNS,
    OPS,
    SUSPENSION_OPS,
    REGULATIONS_DIR,
    SCHEMATA,
    cell_values,
    is_judgment,
    parse_date,
    read_oplog,
    regime_files,
    related_acts,
    split_multi,
)
from .match import haystack, loosen, missing_values, name_score, row_forms, squeeze
from .replay import Op, State, apply, in_replay_order, load_ops, replay

ID_RE = re.compile(r"^[0-9a-f]{40}$")
ISO_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
ISO_PARTIAL_RE = re.compile(r"^\d{4}(?:-\d{2}(?:-\d{2})?)?$")
# A printed label ("Name:", "Title:") left inside a name value.
LEAKED_LABEL_RE = re.compile(r"(?:^|\s)[A-Za-z][\w ().']{0,40}:(?:\s|$)")
# Alias labels and enumeration markers say a name cell holds several names.
ALIAS_MARKER_RE = re.compile(
    r"\b(?:a\.\s?k\.\s?a\.?|f\.\s?k\.\s?a\.?|alias)(?:\s|:)|(?:^|\s)\(?[a-e]\)\s?\S",
    re.IGNORECASE,
)
NAME_COLUMNS = ("name", "alias", "weakAlias", "previousName")
# Columns whose values are short facts: a printed label inside one means two
# fields ran together ("Afghan. Passport no.: …").
SHORT_COLUMNS = (
    "nationality",
    "birthDate",
    "birthPlace",
    "gender",
    "passportNumber",
    "idNumber",
    "taxNumber",
    "registrationNumber",
    "imoNumber",
    "flag",
    "vesselType",
)
DATE_LIKE_RE = re.compile(r"\d{1,2}\.\d{1,2}\.\d{4}")
NUMBER_COLUMNS = ("innCode", "ogrnCode", "kppCode", "okpoCode")
# A legal form cut off a company name ("X Co., Ltd." split at its comma).
NAME_FRAGMENT_RE = re.compile(r"^(?:Ltd|Limited|LLC|JSC|Inc|Co)\.?$", re.IGNORECASE)
# Printed labels in notes whose values have a column of their own.
NOTES_LABELS = {
    "fatherName": re.compile(r"\b(?:Father[’']?s name|Name of father)\s*:", re.I),
    "motherName": re.compile(r"\b(?:Mother[’']?s name|Name of mother)\s*:", re.I),
    "appearance": re.compile(r"\bPhysical description\s*:", re.I),
    "related": re.compile(r"\bAssociated (?:entit|individual|person)\w*\s*:", re.I),
}
# Columns whose values the source often lists with "; ", which separates them.
LISTED_COLUMNS = (
    "address",
    "website",
    "email",
    "phone",
    "country",
    "jurisdiction",
    "legalForm",
    "incorporationDate",
    "registrationNumber",
)
REQUIRED = ("name", "schema", "programKey", "annex", "measure")
MEASURES = frozenset(get_args(Measure))
WRONG_TARGET = 0.5


@dataclass
class Issue:
    level: str
    where: str
    message: str


def iso(value: str) -> date | None:
    if ISO_RE.match(value) is None:
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def check_row(op: Op, issues: list[Issue]) -> None:
    """Contract and plausibility checks that need only the row itself."""
    row, where = op.row, op.where

    def error(message: str) -> None:
        issues.append(Issue("error", where, message))

    def warn(message: str) -> None:
        issues.append(Issue("warning", where, message))

    if row["op"] not in OPS:
        error(f"unknown op {row['op']!r}")
        return
    if ID_RE.match(row["id"]) is None:
        error(f"id must be 40 lowercase hex characters: {row['id']!r}")
    published, effective = iso(row["publishedDate"]), iso(row["effectiveDate"])
    if published is None or effective is None:
        error("publishedDate and effectiveDate must be ISO dates")
    elif is_judgment(op.celex):
        # An annulment takes effect once the period for an appeal has run
        # out (Article 60 of the Statute of the Court of Justice).
        if effective <= published:
            warn(f"effectiveDate {effective} is not after the judgment")
    elif abs((effective - published).days) > 1:
        warn(
            f"effectiveDate {effective} is not within a day of publication; check the final article"
        )
    for column in ("listingDate", "endDate"):
        value = row[column]
        if value != "" and not (ISO_PARTIAL_RE.match(value) or parse_date(value)):
            error(f"{column} has an unknown shape: {value!r}")
    if row["op"] in ("DEL",) + SUSPENSION_OPS:
        filled = [c for c in OPLOG_COLUMNS if row[c] != "" and c not in DEL_COLUMNS]
        if filled:
            error(
                f"{row['op']} rows fill only the key and cross-check columns: {filled}"
            )
        return
    for column in REQUIRED:
        if row[column] == "":
            error(f"{column} is required")
    if row["schema"] != "" and row["schema"] not in SCHEMATA:
        error(f"unknown schema {row['schema']!r}; one of {', '.join(SCHEMATA)}")
    program = get_program_by_key(row["programKey"]) if row["programKey"] else None
    if row["programKey"] and program is None:
        error(f"unknown programKey {row['programKey']!r}")
    if row["measure"] not in MEASURES:
        error(f"unknown measure {row['measure']!r}")
    elif program is not None and row["measure"] not in program.measures:
        error(f"{row['programKey']} does not declare {row['measure']!r}")
    for column in MULTI_COLUMNS:
        if row[column] == "":
            continue
        try:
            values = split_multi(row[column])
        except ValueError as exc:
            error(f"{column}: {exc}")
            continue
        if "" in values or len(set(values)) != len(values):
            error(f"{column} has empty or repeated values")
    for column in NAME_COLUMNS:
        for value in cell_values(row, column):
            if LEAKED_LABEL_RE.search(value) or ALIAS_MARKER_RE.search(value):
                warn(f"{column} holds a printed label or enumeration: {value[:60]!r}")
    for value in cell_values(row, "extra"):
        warn(f"extra holds a value no column fits: {value[:60]!r}")
    for column in SHORT_COLUMNS:
        for value in cell_values(row, column):
            if LEAKED_LABEL_RE.search(value):
                warn(f"{column} holds a printed label: {value[:60]!r}")
    if DATE_LIKE_RE.search(row["birthPlace"]):
        warn(f"birthPlace holds a date: {row['birthPlace']!r}")
    for column in NUMBER_COLUMNS:
        for value in cell_values(row, column):
            if not value.replace(" ", "").isdigit():
                warn(f"{column} holds more than a number: {value[:60]!r}")
    # Ship and company IMO numbers differ in their check digit, so a number
    # whose scheme disagrees with the row's schema identifies another thing.
    for value in cell_values(row, "imoNumber"):
        vessel, company = IMO.is_valid_vessel(value), IMO.is_valid_company(value)
        if not vessel and not company:
            warn(f"imoNumber fails the IMO checksum: {value!r}")
        elif row["schema"] == "Vessel" and not vessel:
            warn(f"imoNumber is a company number on a Vessel: {value!r}")
        elif row["schema"] != "Vessel" and not company:
            warn(f"imoNumber is a ship number on a {row['schema']}: {value!r}")
    for value in cell_values(row, "phone"):
        if DATE_LIKE_RE.search(value):
            warn(f"phone holds a date: {value[:60]!r}")
    for value in cell_values(row, "email"):
        if "@" not in value:
            warn(f"email holds no address: {value[:60]!r}")
    for column in NAME_COLUMNS:
        for value in cell_values(row, column):
            if NAME_FRAGMENT_RE.match(value):
                warn(f"{column} holds a fragment of a name: {value!r}")
    for value in cell_values(row, "notes"):
        for column, label in NOTES_LABELS.items():
            if label.search(value):
                warn(f"notes holds a value for {column}: {value[:60]!r}")
    for column in LISTED_COLUMNS:
        for value in cell_values(row, column):
            if "; " in value:
                warn(f"{column} joins values the source separates: {value[:60]!r}")


def check_file(celex: str, ops: list[Op], issues: list[Issue]) -> None:
    """Checks across the rows of one act's file."""
    if len({op.row["publishedDate"] for op in ops}) > 1:
        issues.append(Issue("error", celex, "publishedDate differs between rows"))
    seen: set[tuple[str, str, str]] = set()
    rows: set[tuple[str, ...]] = set()
    for op in ops:
        if op.key in seen:
            issues.append(
                Issue(
                    "error",
                    op.where,
                    f"id {op.row['id'][:10]} twice in one act for "
                    f"{op.row['programKey']} / {op.row['measure']}",
                )
            )
        seen.add(op.key)
        values = tuple(op.row.values())
        if values in rows:
            issues.append(Issue("error", op.where, "duplicate row"))
        rows.add(values)


def check_op_against_state(op: Op, state: State, issues: list[Issue]) -> None:
    """Plausibility checks of a MOD against the entry it replaces."""
    row = op.row
    entry = state.live.get(op.key)
    if entry is None or row["op"] != "MOD":
        return
    before = entry.row
    if row["annex"] != before["annex"]:
        issues.append(
            Issue(
                "warning",
                op.where,
                f"MOD moves the entry from annex {before['annex']!r} to "
                f"{row['annex']!r}; check that the act restructures or transfers",
            )
        )
    if row["schema"] != before["schema"]:
        issues.append(
            Issue(
                "warning",
                op.where,
                f"MOD changes schema {before['schema']} -> {row['schema']}; "
                "check that the act re-registers the entity",
            )
        )
    old_date, new_date = before["listingDate"], row["listingDate"]
    if old_date not in ("", new_date) and (
        parse_date(old_date) is None or parse_date(old_date) != parse_date(new_date)
    ):
        issues.append(
            Issue(
                "warning",
                op.where,
                f"MOD changes listingDate {before['listingDate']} -> {row['listingDate']}",
            )
        )
    score = name_score(row_forms(row), row_forms(before))
    if score < WRONG_TARGET:
        issues.append(
            Issue(
                "warning",
                op.where,
                f"MOD name {row['name']!r} is far from {before['name']!r} ({score:.2f}); wrong target?",
            )
        )


def check_acts(framework: str, present: set[str], issues: list[Issue]) -> None:
    """Compare the stack's files with the acts CELLAR relates to the framework."""
    acts = {act.celex: act.document_date for act in related_acts(framework)}
    for celex in sorted(present):
        # A corrigendum ("32014R0269R(01)") belongs to the act it corrects.
        base = celex.split("R(")[0]
        # CELLAR misses some links (32023R0426 "amends" 32014D0269); such an
        # act is filed by hand.
        if base != framework and base not in acts:
            issues.append(
                Issue(
                    "warning",
                    celex,
                    "CELLAR relates no such act to the framework; filed by hand?",
                )
            )
    newest = max((acts[c] for c in present if c in acts), default=None)
    for celex, adopted in sorted(acts.items(), key=lambda item: item[1]):
        if newest is not None and adopted <= newest and celex not in present:
            issues.append(
                Issue("warning", framework, f"no file for {celex} ({adopted})")
            )


def validate_framework(framework: str, online: bool = False) -> list[Issue]:
    issues: list[Issue] = []
    try:
        files = load_ops(framework)
    except ValueError as exc:
        return [Issue("error", framework, str(exc))]
    blank = [op.where for _, ops in files for op in ops if op.row["id"] == ""]
    if blank:
        # Replaying rows without ids only produces confusing follow-on errors.
        return [
            Issue("error", where, "empty id; run `python -m tools resolve`")
            for where in blank
        ]
    state = State()
    # A SUS or RES applies after the other ops of its day, so it is ordered
    # against them; two of either kind on the same dates are not.
    slots: dict[tuple[str, str, bool], dict[str, str]] = {}
    for celex, ops in files:
        check_file(celex, ops, issues)
    for op in in_replay_order(files):
        check_row(op, issues)
        suspension = op.row["op"] in SUSPENSION_OPS
        slot = slots.setdefault(
            (op.row["effectiveDate"], op.row["publishedDate"], suspension), {}
        )
        other = slot.get(op.row["id"])
        if other is not None and other != op.celex:
            issues.append(
                Issue(
                    "error",
                    op.where,
                    f"{other} touches the same id on the same dates; order undefined",
                )
            )
        slot[op.row["id"]] = op.celex
        check_op_against_state(op, state, issues)
        errors = len(state.errors)
        apply(state, op)
        issues.extend(
            Issue("error", op.where, e.split(": ", 1)[1])
            for e in state.errors[errors:]
        )
    if online:
        check_acts(framework, {celex for celex, _ in files}, issues)
    return issues


SAME_DAY_RE = re.compile(
    r"enter into force on the (?:date|day) of its publication", re.IGNORECASE
)
NEXT_DAY_RE = re.compile(
    r"enter into force on the (?:day|date) following (?:that|the date) of its "
    r"publication",
    re.IGNORECASE,
)


def act_in_force(text: str, published: str) -> str | None:
    """The entry-into-force date an act's standard final article states."""
    if SAME_DAY_RE.search(text):
        return published
    if NEXT_DAY_RE.search(text):
        return (date.fromisoformat(published) + timedelta(days=1)).isoformat()
    return None


def check_against_act(framework: str, celex: str, issues: list[Issue]) -> None:
    """Check one file against the act it transcribes, if the act is fetched."""
    path = REGULATIONS_DIR / framework / f"{celex}.csv"
    directory = OUT_DIR / celex
    if not (directory / "text.txt").exists():
        return
    meta = json.loads((directory / "meta.json").read_text())
    raw = (directory / "text.txt").read_text(encoding="utf-8")
    text = haystack(raw)
    # A MOD or DEL reproduces its target's row; values carried over from the
    # target need not be printed in this act.
    targets = replay(framework, before=celex).live
    end_of_day: dict[str, State] = {}
    published = published_on(meta)
    if published is None:
        raise ValueError(f"CELLAR gives {celex} no publication date")
    # CELLAR records no entry into force for corrigenda; they take effect on
    # publication.
    in_force = meta["entry_into_force"] or [published]
    for line, row in enumerate(read_oplog(path), start=2):
        where = f"{celex}:{line}"
        key = (row["id"], row["programKey"], row["measure"])
        target = targets.get(key)
        if row["op"] in SUSPENSION_OPS:
            # A SUS or RES applies after the other ops of its day, which may
            # list or amend the entry it targets.
            effective = row["effectiveDate"]
            if effective not in end_of_day:
                end_of_day[effective] = replay(framework, as_of=effective)
            state = end_of_day[effective]
            target = state.live.get(key) or state.lapsed.get(key)
        carried = target.row if target is not None and row["op"] != "ADD" else None
        if row["publishedDate"] != published:
            issues.append(
                Issue(
                    "error",
                    where,
                    f"publishedDate {row['publishedDate']} is not CELLAR's {published}",
                )
            )
        # A judgment has no entry into force; `check_row` checks its date.
        if row["effectiveDate"] not in in_force and not is_judgment(celex):
            stated = act_in_force(text, published)
            agrees = "agrees" if stated == row["effectiveDate"] else "disagrees"
            issues.append(
                Issue(
                    "warning",
                    where,
                    f"effectiveDate {row['effectiveDate']} is not CELLAR's {in_force}; "
                    f"the act's final article says {stated} ({agrees})",
                )
            )
        # A judgment names the designee it annuls, though not always as the
        # list does.
        if is_judgment(celex) and row["op"] == "DEL":
            if missing_values(row, haystack(raw, loose=True), loose=True):
                issues.append(
                    Issue(
                        "warning",
                        where,
                        f"name not in the judgment: {row['name']!r}; "
                        "check that it annuls this designation",
                    )
                )
        for column, value in missing_values(row, text, carried=carried):
            previous = cell_values(carried, column) if carried is not None else []
            if any(corrected_in_place(value, p, text) for p in previous):
                continue
            issues.append(
                Issue("error", where, f"{column} not in the act: {value[:80]!r}")
            )


def corrected_in_place(value: str, previous: str, text: str) -> bool:
    """Tell whether `value` is `previous` with one span replaced as `text` prints it.

    A corrigendum's "for … read …" reprints only the corrected words of a long
    value; the words around them are carried from the entry it corrects. A
    correction that only deletes words reprints none of its own, so four
    words around the cut, shifted inwards at a value's start or end, must be
    printed together; fewer than three words settle nothing.
    """
    new_words, old_words = value.split(), previous.split()
    matcher = difflib.SequenceMatcher(a=old_words, b=new_words, autojunk=False)
    changed = False
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag == "equal":
            continue
        new = " ".join(new_words[j1:j2])
        old = " ".join(old_words[i1:i2])
        if new == "":
            start = min(max(j1 - 2, 0), max(len(new_words) - 4, 0))
            window = new_words[start : start + 4]
            if len(window) < 3:
                return False
            new = " ".join(window)
        if not new or new not in text or (old and old not in text):
            return False
        changed = True
    return changed


CONSOLIDATION_RE = re.compile(r"^0\d{4}[A-Z]\d{4}-(\d{4})(\d{2})(\d{2})$")
# Header lines of a EUR-Lex consolidation: "►M2 | COUNCIL IMPLEMENTING
# REGULATION (EU) 2017/1568 of …" and "►C1 | Corrigendum, OJ L 251, …
# (2017/1568)".
AMENDED_RE = re.compile(
    r"^►?M\d+ \| .*?(REGULATION|DECISION)\b[^|]*?\([A-Za-z]+\) ((?:No )?\d+/\d+)",
    re.IGNORECASE,
)
# Acts whose text is wholly superseded are listed without the "►".
CORRECTED_RE = re.compile(
    r"^►?C\d+ \| Corrigendum.*\((?:\((?:EU|EC)\) )?((?:No )?\d+/\d+)\)"
)


def cited_acts(text: str) -> tuple[set[str], dict[str, int]]:
    """Read the acts a consolidation's header lists as amending or correcting.

    Returns the CELEXes of the "Amended by" acts and, per corrected act, how
    many corrigenda the "Corrected by" list cites.
    """
    amended: set[str] = set()
    corrected: dict[str, int] = {}
    for line in text.splitlines():
        if line.startswith("▼B"):
            break
        amending = AMENDED_RE.match(line)
        if amending is not None:
            celex = act_celex(*amending.groups())
            if celex is not None:
                amended.add(celex)
            continue
        correcting = CORRECTED_RE.match(line)
        if correcting is not None:
            celex = act_celex("REGULATION", *correcting.groups())
            if celex is not None:
                corrected[celex] = corrected.get(celex, 0) + 1
    return amended, corrected


def act_celex(kind: str, citation: str) -> str | None:
    """Turn a printed act number ("No 284/2014", "2017/1548") into a CELEX."""
    match = re.fullmatch(r"(No )?(\d+)/(\d+)", citation)
    if match is None:
        return None
    marker, first, second = match.groups()
    letter = "D" if "DECISION" in kind.upper() else "R"
    # Acts numbered before 2015 print "No" and number/year, so "No 1957/2005"
    # is the 1957th act of 2005; acts since 2015 print year/number.
    if marker is None and len(first) == 4 and 1950 < int(first) < 2100:
        year, number = first, second
    elif len(second) == 4 and 1950 < int(second) < 2100:
        year, number = second, first
    else:
        return None
    return f"3{year}{letter}{int(number):04d}"


def compare(framework: str, consolidation: str) -> int:
    """Check a replay against a EUR-Lex consolidation's text; return errors.

    Every value of every live entry must be printed in the consolidation, up
    to case and the typography of quotes and dashes; a value that differs
    only in spacing is a warning. A deleted entry whose name is still printed
    is a warning, as another entry may name it, unless a live entry carries
    the name. The acts and corrigenda the consolidation's header cites are
    compared with the stack's files.
    Entries printed in the consolidation but missing from the replay are not
    detected: finding entries takes reading the layout.
    """
    match = CONSOLIDATION_RE.match(consolidation)
    if match is None:
        raise click.UsageError(f"not a consolidated CELEX: {consolidation}")
    as_of = "-".join(match.group(1, 2, 3))
    directory = OUT_DIR / consolidation
    if not (directory / "text.txt").exists():
        with cli_client() as client:
            fetch_act(client, consolidation, directory)
    raw = (directory / "text.txt").read_text(encoding="utf-8")
    # Consolidations recase names and retypeset quotes, so match loosely.
    text = haystack(raw, loose=True)
    squeezed = squeeze(text)
    files = {path.stem for path in regime_files(framework)}
    amended, corrected = cited_acts(raw)
    later: list[str] = []
    if any(stem.startswith(f"{c}R(") for c in corrected for stem in files):
        # EUR-Lex folds corrigenda published after a consolidation's date
        # into it; the stack files them on their own, later dates.
        later = [
            act.celex
            for act in related_acts(framework)
            if act.relation == "corrects" and act.document_date > as_of
        ]
    fold: set[str] = set()
    for celex, count in corrected.items():
        mine = {stem for stem in files if stem.startswith(f"{celex}R(")}
        folded = [c for c in later if c in mine]
        fold.update(folded[: max(count - len(mine - set(later)), 0)])
    state = replay(framework, as_of=as_of, fold=frozenset(fold))
    unfiled = sorted(amended - files)
    errors = 0
    for celex in unfiled:
        errors += 1
        click.echo(f"ERROR    {consolidation} is amended by {celex}, which has no file")
    # With acts the stack lacks folded into the consolidation, a mismatch may
    # be theirs: report it for review rather than as an error.
    level = "WARNING" if unfiled else "ERROR"
    for entry in state.live.values():
        where = f"{entry.row['id'][:10]} {entry.row['name'][:40]!r}"
        missing = missing_values(entry.row, text, loose=True)
        spacing = [c for c, v in missing if "".join(loosen(v).split()) in squeezed]
        differs = [(c, v) for c, v in missing if c not in spacing]
        if spacing:
            click.echo(f"WARNING  {where}: {', '.join(spacing)} differ only in spacing")
        if differs:
            if level == "ERROR":
                errors += 1
            column, value = differs[0]
            columns = ", ".join(sorted({c for c, _ in differs}))
            click.echo(
                f"{level:8} {where}: {columns} not in {consolidation} "
                f"(e.g. {column} {value[:50]!r})"
            )
    live_names = {loosen(" ".join(e.row["name"].split())) for e in state.live.values()}
    for entry in state.deleted.values():
        name = loosen(" ".join(entry.row["name"].split()))
        # A designee moved to another annex or relisted under a new id keeps
        # its name in print, under the live entry.
        if name in text and name not in live_names:
            click.echo(
                f"WARNING  {entry.row['id'][:10]} deleted, but "
                f"{entry.row['name'][:40]!r} is printed in {consolidation}"
            )
    for celex, count in sorted(corrected.items()):
        mine = {stem for stem in files if stem.startswith(f"{celex}R(")}
        before = len(mine - set(later))
        if before == count:
            continue
        message = (
            f"{consolidation} cites {count} corrigenda of {celex}; the stack "
            f"has {before} published by {as_of}"
        )
        if before < count <= before + len(mine & set(later)):
            click.echo(f"WARNING  {message}, and folds in later ones")
            continue
        errors += 1
        click.echo(f"ERROR    {message}")
    parts: dict[str, int] = {}
    for entry in state.live.values():
        parts[entry.row["annex"]] = parts.get(entry.row["annex"], 0) + 1
    click.echo(
        "live entries per annex part (check against the printed entries): "
        + ", ".join(f"{annex or '-'} {n}" for annex, n in sorted(parts.items()))
    )
    click.echo(
        f"{consolidation}: {len(state.live)} live entries as of {as_of}, "
        f"{len(state.lapsed)} lapsed, {errors} errors"
    )
    return errors


@click.command("check")
@click.argument("frameworks", nargs=-1)
@click.option(
    "--online", is_flag=True, help="Also check the files against CELLAR's act list."
)
@click.option(
    "--fetch",
    is_flag=True,
    help="Fetch acts not yet in tools/out/ so every file is checked against its act.",
)
def check_command(frameworks: tuple[str, ...], online: bool, fetch: bool) -> None:
    """Check the op-log stacks of FRAMEWORKS (default: all of them).

    Files whose act is in tools/out/ (see `act`) are also checked against
    the act's text; `--fetch` fetches the missing ones first.
    """
    names = frameworks or tuple(
        sorted(p.name for p in REGULATIONS_DIR.iterdir() if p.is_dir())
    )
    failed = False
    for framework in names:
        issues = validate_framework(framework, online=online)
        if not any(i.level == "error" for i in issues):
            for path in regime_files(framework):
                if fetch and not (OUT_DIR / path.stem / "text.txt").exists():
                    try:
                        obtain_act(path.stem, OUT_DIR / path.stem)
                    except requests.RequestException as exc:
                        issues.append(
                            Issue(
                                "warning",
                                path.stem,
                                f"not checked against the act, which did not "
                                f"download: {exc}",
                            )
                        )
                check_against_act(framework, path.stem, issues)
        for issue in issues:
            click.echo(f"{issue.level.upper():8} {issue.where}: {issue.message}")
        errors = sum(1 for i in issues if i.level == "error")
        click.echo(f"{framework}: {errors} errors, {len(issues) - errors} warnings")
        failed = failed or errors > 0
    sys.exit(1 if failed else 0)


def latest_consolidation(framework: str) -> str | None:
    """The newest consolidation CELLAR exposes for a framework act, if any."""
    with cli_client() as client:
        return client.query_act(framework).latest_consolidated


@click.command("compare")
@click.argument("framework", required=False)
@click.argument("consolidation", required=False)
def compare_command(framework: str | None, consolidation: str | None) -> None:
    """Check replays against the text of EUR-Lex consolidations.

    CONSOLIDATION is a consolidated CELEX such as 02014R0269-20140512; without
    it, FRAMEWORK is checked against the newest consolidation CELLAR exposes,
    and without either, every framework is. Entries a consolidation prints
    but the replay lacks are not detected: count them per annex part against
    the live counts this prints.
    """
    names = (
        [framework]
        if framework is not None
        else sorted(p.name for p in REGULATIONS_DIR.iterdir() if p.is_dir())
    )
    failed = False
    for name in names:
        chosen = (
            consolidation if consolidation is not None else latest_consolidation(name)
        )
        if chosen is None:
            click.echo(f"ERROR    {name}: CELLAR exposes no consolidation")
            failed = True
            continue
        click.echo(f"{name}: comparing with {chosen}")
        failed = compare(name, chosen) > 0 or failed
    sys.exit(1 if failed else 0)
