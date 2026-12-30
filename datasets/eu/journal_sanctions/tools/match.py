"""Match names and values: earlier designations, and printed text.

Amending acts address existing entries by name, often in a different form
than the one listed: reordered ("Ozerov, Viktor" / "Viktor OZEROV"), with a
patronymic added, a title prefixed, or a different transliteration. `rank`
compares transliterated token sets fuzzily across every name-like value on
both sides, and weighs in the printed listing date (replacement entries
reprint it) and the date of birth. `missing_values` looks a row's values up
in an act's or a consolidation's text.
"""

import html
import re
import unicodedata
from dataclasses import dataclass

from normality import ascii_text
from rigour.names import tokenize_name
from rigour.text.distance import levenshtein_similarity

from .common import OP_COLUMNS, OPLOG_COLUMNS, cell_values, parse_date, split_multi
from .replay import Entry

NAME_COLUMNS = ("name", "alias", "weakAlias", "previousName")
PAREN_RE = re.compile(r"\(([^()]*)\)")
AKA_RE = re.compile(r"\b(?:a\.k\.a\.?|f\.k\.a\.?|alias)\s", re.IGNORECASE)
# Quotes often abut words without a space (‘Crimea’‘Chernomorneftegaz’).
QUOTES_RE = re.compile(r"[‘’“”'\"«»]")
IMO_RE = re.compile(r"\b\d{7}\b")
TOKEN_MATCH = 0.7
LISTING_BONUS = 0.3
RECORD_BONUS = 0.15
ANNEX_BONUS = 0.1
PRIMARY_BONUS = 0.2
# A match through an alias ranks below the same match on the primary names:
# UN-style lists reuse one person's alias as another's name.
ALIAS_WEIGHT = 0.9
BIRTH_BONUS = 0.2
# An IMO number identifies one hull, whatever the vessel is renamed to.
IMO_BONUS = 1.0
BIRTH_CONFLICT = -0.2
ACCEPT = 0.9
CONTAINED = 0.7
MARGIN = 0.25


def name_forms(value: str) -> list[list[str]]:
    """Token lists for a printed name and each parenthesised or a.k.a. part."""
    parts = [PAREN_RE.sub(" ", value), *PAREN_RE.findall(value)]
    forms: list[list[str]] = []
    for part in parts:
        for segment in AKA_RE.split(part):
            text = ascii_text(QUOTES_RE.sub(" ", segment)) or ""
            tokens = [t for t in tokenize_name(text.casefold()) if len(t) > 1]
            if tokens:
                forms.append(tokens)
    return forms


def row_forms(row: dict[str, str]) -> list[list[str]]:
    forms: list[list[str]] = []
    for column in NAME_COLUMNS:
        for value in cell_values(row, column):
            forms.extend(name_forms(value))
    return forms


def token_overlap(left: list[str], right: list[str]) -> float:
    """Dice-style overlap of two token lists, with fuzzy token matches.

    A name extended by more parts ("Taha" / "Ahmad Taha Khalid Abdul Qadir")
    keeps a floor score when every token of the shorter one is matched.
    """
    unused = list(right)
    matched, count = 0.0, 0
    for token in left:
        best, best_sim = None, 0.0
        for other in unused:
            sim = levenshtein_similarity(token, other)
            if sim > best_sim:
                best, best_sim = other, sim
        if best is not None and best_sim >= TOKEN_MATCH:
            unused.remove(best)
            matched += best_sim
            count += 1
    dice = 2 * matched / (len(left) + len(right))
    if count == min(len(left), len(right)):
        return max(dice, CONTAINED)
    return dice


def name_score(query: list[list[str]], candidate: list[list[str]]) -> float:
    return max((token_overlap(q, c) for q in query for c in candidate), default=0.0)


def dates(cell: str) -> set[tuple[int, int, int]]:
    found = {parse_date(value) for value in split_multi(cell) if value}
    return {d for d in found if d is not None}


@dataclass
class Match:
    entry: Entry
    score: float
    evidence: str


def imo_numbers(row: dict[str, str]) -> set[str]:
    """The seven-digit IMO numbers in a row's `imoNumber` cell."""
    return {m for v in cell_values(row, "imoNumber") for m in IMO_RE.findall(v)}


def rank(row: dict[str, str], entries: list[Entry]) -> list[Match]:
    """Score live entries of the same schema, program and measure against a row."""
    query = row_forms(row)
    primary = name_forms(row["name"])
    births = dates(row["birthDate"])
    listing = parse_date(row["listingDate"])
    imos = imo_numbers(row)
    matches: list[Match] = []
    for entry in entries:
        other = entry.row
        if (other["schema"], other["programKey"], other["measure"]) != (
            row["schema"],
            row["programKey"],
            row["measure"],
        ):
            continue
        score = max(
            name_score(primary, name_forms(other["name"])),
            ALIAS_WEIGHT * name_score(query, row_forms(other)),
        )
        evidence = [f"name {score:.2f}"]
        # The act names the entry exactly as it is listed.
        if any(
            sorted(q) == sorted(c) for q in primary for c in name_forms(other["name"])
        ):
            score += PRIMARY_BONUS
            evidence.append("primary")
        if row["annex"] != "" and row["annex"] == other["annex"]:
            score += ANNEX_BONUS
            evidence.append("annex")
        if row["recordId"] != "" and row["recordId"] == other["recordId"]:
            score += RECORD_BONUS
            evidence.append("recordId")
        if listing is not None and listing == parse_date(other["listingDate"]):
            score += LISTING_BONUS
            evidence.append("listingDate")
        if imos & imo_numbers(other):
            score += IMO_BONUS
            evidence.append("imoNumber")
        other_births = dates(other["birthDate"])
        if births and other_births:
            if births & other_births:
                score += BIRTH_BONUS
                evidence.append("birthDate")
            else:
                score += BIRTH_CONFLICT
                evidence.append("birthDate conflict")
        matches.append(Match(entry, score, ", ".join(evidence)))
    matches.sort(key=lambda m: m.score, reverse=True)
    return matches


def decide(matches: list[Match]) -> Match | None:
    """The top match if it is strong and clearly ahead of the runner-up."""
    if not matches or matches[0].score < ACCEPT:
        return None
    if len(matches) > 1 and matches[0].score - matches[1].score < MARGIN:
        return None
    return matches[0]


def describe(match: Match) -> str:
    row = match.entry.row
    return (
        f"{match.score:.2f} {row['id'][:10]} {row['annex']}#{row['recordId']} "
        f"{row['name']} [{match.evidence}]"
    )


# Columns that carry the transcriber's context rather than printed text, so
# they are never looked up in an act's text.
CONTEXT_COLUMNS = frozenset(
    OP_COLUMNS + ("programKey", "measure", "schema", "annex", "recordId", "status")
)
# EUR-Lex consolidation change markers: "▼B", "▼M12", "►C3", "◄".
MARKER_RE = re.compile(r"[▼►][A-Z]\d*(?: —+)?|◄")
SEPARATOR_RE = re.compile(r" [¶|‖] ")


# Typographic variants EUR-Lex editors change between an act and its
# consolidation.
LOOSE_CHARS = str.maketrans(
    {c: "'" for c in '‘’“”„«»"`´'}
    | {c: "-" for c in "‐‑‒–—"}
    # Cyrillic letters that look like Latin ones and get swapped in print.
    | dict(zip("аеіорсхуј", "aeiopcxyj"))
    # Romanian cedilla letters, which consolidations print with a comma below.
    | dict(zip("ţşŢŞ", "țșȚȘ"))
    # Arabic yeh, alef maksura and kaf, which Persian text prints as the
    # Farsi yeh and keheh; consolidations swap them freely.
    | dict(zip("يىك", "ییک"))
)


# UN lists print names in numbered parts ("1: ABU 2: ZAYD"); transcriptions
# join them.
NAME_PART_RE = re.compile(r"(?<![\w:])\d{1,2}: ")
# Brackets left empty where an act prints a word as an image ("Bashar ( )
# AL-ASSAD ( )"), or several images between printed commas ("Ikhtiyar ( , ,
# )"); transcriptions leave the images out. Inside a closing bracket the
# empty one takes its leading space with it ("(a.k.a. Al Akhras ( ))").
EMPTY_BRACKETS_RE = re.compile(r"\s*\(\s*(?:,\s*)*\)(?=\))|\(\s*(?:,\s*)*\)")


# Some acts label every part of a name ("Last name : ELHASSAN First name(s) :
# Gaffar Mohammed"); transcriptions join the parts. A label is up to three
# words before a colon, between two parts of the name.
LABEL_GAP = r" (?:[^\W\d][\w()]*(?: [^\W\d][\w()]*){0,2} ?: )?"


def labelled_name(needle: str, text: str) -> bool:
    """Whether a name is printed in `text` with short labels between its parts."""
    pattern = LABEL_GAP.join(re.escape(part) for part in needle.split(" "))
    return re.search(pattern, text) is not None


def loosen(text: str) -> str:
    """Casefold and unify quotes, dashes and lookalike letters, for
    consolidation lookups. Compatibility forms (presentation-form Arabic
    glyphs, ligatures) fold to their base letters first."""
    return unicodedata.normalize("NFKC", text.casefold()).translate(LOOSE_CHARS)


def haystack(text: str, loose: bool = False) -> str:
    """Flatten a rendered `text.txt` for value lookups.

    Render separators and consolidation change markers become spaces, and
    whitespace collapses, so a value split across paragraphs or cells by the
    rendering still matches. UN name-part labels and empty brackets go, as
    transcriptions join the parts and leave out images; the text as printed
    follows on a line of its own, so a value that prints such a label itself
    ("Squad 22: ZOV") still matches, and no lookup value spans the two.
    `loose` also applies `loosen`.
    """
    text = SEPARATOR_RE.sub(" ", MARKER_RE.sub(" ", text))
    # Some acts print character references escaped twice or more
    # ("&amp;amp;#x042D;"); the name they encode is what was meant.
    while (unescaped := html.unescape(text)) != text:
        text = unescaped
    printed = " ".join(text.split())
    joined = " ".join(EMPTY_BRACKETS_RE.sub("", NAME_PART_RE.sub("", text)).split())
    text = joined if joined == printed else f"{joined}\n{printed}"
    return loosen(text) if loose else text


def squeeze(text: str) -> str:
    """A `haystack` without spaces, for lookups that ignore spacing; its
    joined and printed versions stay on separate lines, so no lookup value
    spans the two."""
    return "\n".join("".join(line.split()) for line in text.split("\n"))


def missing_values(
    row: dict[str, str],
    text: str,
    loose: bool = False,
    carried: dict[str, str] | None = None,
) -> list[tuple[str, str]]:
    """List the (column, value) pairs of a row not printed in `text`.

    `text` is a `haystack` built with the same `loose`. Multi-value cells are
    looked up element by element; context columns are skipped. A MOD or DEL
    reproduces its target's row, so values equal to the target's (`carried`)
    need not be printed in the act.
    """
    missing: list[tuple[str, str]] = []
    for column in OPLOG_COLUMNS:
        if column in CONTEXT_COLUMNS or row[column] == "":
            continue
        previous = cell_values(carried, column) if carried is not None else []
        for value in cell_values(row, column):
            if value in previous:
                continue
            needle = " ".join(value.split())
            if loose:
                needle = loosen(needle)
            if needle in text:
                continue
            # A passage continued across a page break is printed as two table
            # rows, with the other cells of the first row in between; each of
            # its sentences is still printed whole.
            sentences = SENTENCE_RE.split(needle)
            if len(sentences) > 1 and all(s in text for s in sentences):
                continue
            if column in NAME_COLUMNS and labelled_name(needle, text):
                continue
            missing.append((column, value))
    return missing


SENTENCE_RE = re.compile(r"(?<=\.)\s+")
