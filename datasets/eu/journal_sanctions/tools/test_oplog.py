"""Replay and validation rules on small synthetic stacks.

Run from the dataset directory: `python -m pytest --import-mode=importlib tools/`.
"""

import base64
import json
from pathlib import Path

import click
import pytest
from lxml import html
from zavod.shed.ojeu.cellar import RelatedAct

from . import act, check, common, lookup, migrate
from . import replay as replay_module
from .__main__ import cli
from .common import OPLOG_COLUMNS, cell_values, encode_row, parse_date, write_oplog
from .match import decide, haystack, loosen, missing_values, rank, squeeze
from .replay import Entry, Op, replay

FRAMEWORK = "32099R0001"
ACTS = [("32099R0002", "2099-02-01"), ("32099R0003", "2099-03-01")]
ALICE = "a" * 40
BOB = "b" * 40
VESSEL = "d" * 40


def make_row(op: str, id: str, published: str, **values: str) -> dict[str, str]:
    row = dict.fromkeys(OPLOG_COLUMNS, "")
    row.update(op=op, id=id, publishedDate=published, effectiveDate=published)
    row.update(programKey="EU-UKR", annex="I", measure="Asset freeze", schema="Person")
    row.update(values)
    return row


@pytest.fixture
def stack(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(common, "REGULATIONS_DIR", tmp_path / "regulations")
    acts = [RelatedAct(a, FRAMEWORK, "amends", None, d, "REG_IMPL") for a, d in ACTS]
    monkeypatch.setattr(check, "related_acts", lambda framework: acts)
    directory = tmp_path / "regulations" / FRAMEWORK
    directory.mkdir(parents=True)
    write_oplog(
        directory / f"{FRAMEWORK}.csv",
        [
            make_row(
                "ADD",
                ALICE,
                "2099-01-01",
                recordId="1",
                name="Alice Smith",
                listingDate="1.1.2099",
                reason="Listed.",
            ),
            make_row(
                "ADD",
                BOB,
                "2099-01-01",
                recordId="2",
                name="Bob Jones",
                birthDate="2.2.1960",
                listingDate="1.1.2099",
                reason="Listed.",
            ),
        ],
    )
    return directory


def errors(framework: str = FRAMEWORK) -> list[str]:
    return [
        i.message for i in check.validate_framework(framework) if i.level == "error"
    ]


def test_replay_mod_del_and_dates(stack: Path) -> None:
    write_oplog(
        stack / "32099R0002.csv",
        [
            make_row(
                "MOD",
                ALICE,
                "2099-02-01",
                recordId="1",
                name="Alice SMITH",
                listingDate="1.1.2099",
                reason="Changed.",
            ),
            make_row("DEL", BOB, "2099-02-01", recordId="2", name="Bob Jones"),
        ],
    )
    state = replay(FRAMEWORK)
    assert state.errors == []
    (alice,) = state.live.values()
    assert alice.row["name"] == "Alice SMITH"
    assert alice.listed_published == "2099-01-01"
    assert alice.modified == "2099-02-01"
    assert len(state.deleted) == 1
    # A view before the amending act still has both designations.
    assert len(replay(FRAMEWORK, as_of="2099-01-15").live) == 2
    assert errors() == []


def test_relisting_starts_a_new_period(stack: Path) -> None:
    write_oplog(
        stack / "32099R0002.csv",
        [
            make_row("DEL", BOB, "2099-02-01", recordId="2", name="Bob Jones"),
        ],
    )
    write_oplog(
        stack / "32099R0003.csv",
        [
            make_row(
                "ADD",
                BOB,
                "2099-03-01",
                recordId="1",
                name="Bob Jones",
                listingDate="1.3.2099",
                reason="Relisted.",
            ),
        ],
    )
    state = replay(FRAMEWORK)
    assert state.errors == []
    bob = next(e for e in state.live.values() if e.row["id"] == BOB)
    assert bob.listed_published == "2099-03-01"


def test_replay_errors(stack: Path) -> None:
    write_oplog(
        stack / "32099R0002.csv",
        [
            make_row("ADD", ALICE, "2099-02-01", name="Alice Smith", reason="Again."),
            make_row("MOD", "c" * 40, "2099-02-01", name="Carol", reason="X."),
            make_row("DEL", BOB, "2099-02-01", recordId="2", name="Robert Jones"),
        ],
    )
    found = errors()
    assert any("ADD of live" in e for e in found)
    assert any("MOD of missing" in e for e in found)
    assert any("does not match the live" in e for e in found)


def test_suspension_survives_a_mod_and_ends_with_res(stack: Path) -> None:
    write_oplog(
        stack / "32099R0002.csv",
        [make_row("SUS", BOB, "2099-02-01", recordId="2", name="Bob Jones")],
    )
    write_oplog(
        stack / "32099R0003.csv",
        [
            make_row(
                "MOD",
                BOB,
                "2099-03-01",
                recordId="2",
                name="Bob JONES",
                birthDate="2.2.1960",
                listingDate="1.1.2099",
                reason="Listed.",
            ),
        ],
    )
    state = replay(FRAMEWORK)
    assert state.errors == []
    bob = next(e for e in state.live.values() if e.row["id"] == BOB)
    assert bob.suspended_by == "32099R0002"
    alice = next(e for e in state.live.values() if e.row["id"] == ALICE)
    assert alice.suspended_by is None
    assert replay(FRAMEWORK, as_of="2099-01-15").live[bob_key()].suspended_by is None
    assert errors() == []

    write_oplog(
        stack / "32099R0004.csv",
        [make_row("RES", BOB, "2099-04-01", recordId="2", name="Bob JONES")],
    )
    assert replay(FRAMEWORK).live[bob_key()].suspended_by is None
    assert errors() == []


def bob_key() -> tuple[str, str, str]:
    return (BOB, "EU-UKR", "Asset freeze")


def test_a_suspension_applies_after_a_same_day_listing(stack: Path) -> None:
    # The suspending act sorts first, as 2026/2828 does before 2026/2829.
    carol = "c" * 40
    write_oplog(
        stack / "32099R0002.csv",
        [make_row("SUS", carol, "2099-02-01", recordId="3", name="Carol Ltd")],
    )
    write_oplog(
        stack / "32099R0003.csv",
        [
            make_row(
                "ADD",
                carol,
                "2099-02-01",
                recordId="3",
                name="Carol Ltd",
                reason="Listed.",
            ),
        ],
    )
    state = replay(FRAMEWORK)
    assert state.errors == []
    assert state.live[(carol, "EU-UKR", "Asset freeze")].suspended_by == "32099R0002"
    assert errors() == []


def test_suspension_errors(stack: Path) -> None:
    write_oplog(
        stack / "32099R0002.csv",
        [
            make_row("SUS", BOB, "2099-02-01", recordId="2", name="Bob Jones"),
            make_row("RES", ALICE, "2099-02-01", recordId="1", name="Alice Smith"),
            make_row("SUS", "c" * 40, "2099-02-01", name="Carol Ltd"),
            make_row(
                "SUS", "e" * 40, "2099-02-01", name="Eve", reason="Not allowed."
            ),
        ],
    )
    write_oplog(
        stack / "32099R0003.csv",
        [make_row("SUS", BOB, "2099-03-01", recordId="2", name="Bob Jones")],
    )
    found = errors()
    assert any("RES of unsuspended" in e for e in found)
    assert any("SUS of missing" in e for e in found)
    assert any("SUS rows fill only" in e for e in found)
    assert any("suspended by 32099R0002" in e for e in found)


def test_a_relisting_starts_unsuspended(stack: Path) -> None:
    write_oplog(
        stack / "32099R0002.csv",
        [make_row("SUS", BOB, "2099-02-01", recordId="2", name="Bob Jones")],
    )
    write_oplog(
        stack / "32099R0003.csv",
        [
            make_row("DEL", BOB, "2099-03-01", recordId="2", name="Bob Jones"),
        ],
    )
    write_oplog(
        stack / "32099R0004.csv",
        [make_row("ADD", BOB, "2099-04-01", recordId="5", name="Bob Jones")],
    )
    assert replay(FRAMEWORK).live[bob_key()].suspended_by is None
    assert errors() == []


def test_a_relisting_may_change_the_schema(stack: Path) -> None:
    write_oplog(
        stack / "32099R0002.csv",
        [make_row("DEL", BOB, "2099-02-01", recordId="2", name="Bob Jones")],
    )
    write_oplog(
        stack / "32099R0003.csv",
        [
            make_row(
                "ADD", BOB, "2099-03-01", recordId="2", name="Bob Ltd", schema="Company"
            )
        ],
    )
    assert not any("now Company" in e for e in errors())
    bob = next(e for e in replay(FRAMEWORK).live.values() if e.row["id"] == BOB)
    assert bob.row["schema"] == "Company"


def test_a_new_listing_of_a_known_id_keeps_its_schema(stack: Path) -> None:
    # Only a relisting of a deleted key may change it: a second measure of
    # the same id is the same designee.
    write_oplog(
        stack / "32099R0002.csv",
        [
            make_row(
                "ADD",
                BOB,
                "2099-02-01",
                recordId="2",
                name="Bob Ltd",
                schema="Company",
                measure="Travel ban",
            )
        ],
    )
    assert any("was Person, now Company" in e for e in errors())


def test_row_contract_errors(stack: Path) -> None:
    write_oplog(
        stack / "32099R0002.csv",
        [
            make_row("DEL", BOB, "2099-02-01", name="Bob Jones", reason="Not allowed."),
            make_row("MOD", "short", "2099-02-03", name="Alice Smith"),
            make_row(
                "ADD",
                "d" * 40,
                "2099-02-01",
                name="Dan",
                schema="Person",
                flag="Russia",
                reason="Vessel property.",
            ),
            make_row(
                "ADD", "e" * 40, "2099-02-01", recordId="9", name="Eve", schema="Thing"
            ),
        ],
    )
    found = errors()
    assert any("DEL rows fill only" in e for e in found)
    assert any("40 lowercase hex" in e for e in found)
    assert any("publishedDate differs" in e for e in found)
    assert any("unknown schema 'Thing'" in e for e in found)
    assert not any("flag" in e for e in found)


def test_unknown_act_and_coverage(stack: Path) -> None:
    write_oplog(stack / "32099R0003.csv", [])
    write_oplog(stack / "32099R0099.csv", [])
    issues = check.validate_framework(FRAMEWORK, online=True)
    unrelated = [i for i in issues if i.where == "32099R0099"]
    assert [i.level for i in unrelated] == ["warning"]
    assert "CELLAR relates no such act" in unrelated[0].message
    messages = [i.message for i in issues]
    assert any("no file for 32099R0002" in m for m in messages)


def test_lookup_reordered_and_transliterated(stack: Path) -> None:
    state = replay(FRAMEWORK)
    query = make_row(
        "MOD",
        "",
        "2099-02-01",
        name="JONES, Bob",
        alias="Боб Джонс",
        birthDate="02.02.1960",
        listingDate="1.1.2099",
    )
    chosen = decide(rank(query, list(state.live.values())))
    assert chosen is not None and chosen.entry.row["id"] == BOB
    stranger = make_row(
        "MOD", "", "2099-02-01", name="Carol White", listingDate="5.5.2099"
    )
    assert decide(rank(stranger, list(state.live.values()))) is None


def test_parse_date_shapes() -> None:
    assert parse_date("28.2.2011") == (2011, 2, 28)
    assert parse_date("2 December 1985") == (1985, 12, 2)
    assert parse_date("26 Feb. 2011") == (2011, 2, 26)
    assert parse_date("4 Sept. 2003") == (2003, 9, 4)
    assert parse_date("26 Feb 2011") is None
    assert parse_date("approximately 1962") is None


def test_parse_date_dotted_with_space() -> None:
    # Acts print "24.12. 2001", a space after a dot of a dotted date.
    assert parse_date("24.12. 2001") == (2001, 12, 24)
    assert parse_date("7. 9.1967") == (1967, 9, 7)
    assert parse_date("24.12.  2001") is None
    assert parse_date("24 .12.2001") is None


def test_encode_row_round_trip() -> None:
    row = encode_row(
        {"op": "ADD", "name": "Foo", "alias": ["A; B", 'C "D"'], "reason": "R."}
    )
    assert row["alias"] == '"A; B"; "C ""D"""'
    assert cell_values(row, "alias") == ["A; B", 'C "D"']
    assert cell_values(row, "reason") == ["R."]
    assert cell_values(row, "notes") == []
    assert cell_values(row, "name") == ["Foo"]
    with pytest.raises(ValueError):
        encode_row({"name": ["A", "B"]})
    with pytest.raises(ValueError):
        encode_row({"alias": ["A", "A"]})
    with pytest.raises(ValueError):
        encode_row({"nickname": "A"})


def test_missing_values() -> None:
    text = haystack(
        "▼M3 (1) | Ivan PETROV ¶ Born 1.1.1960. ►M4 Adviser◄ to the ¶ minister."
    )
    row = encode_row(
        {
            "op": "ADD",
            "id": "a" * 40,
            "programKey": "EU-XYZ",
            "name": "Ivan PETROV",
            "birthDate": "1.1.1960",
            "reason": "Adviser to the minister.",
            "alias": ["Ivan Petrov", "Ivan PETROV"],
        }
    )
    assert missing_values(row, text) == [("alias", "Ivan Petrov")]


def test_alias_markers_warn() -> None:
    issues: list[check.Issue] = []
    for alias in ["a) Sangin b) Sangeen", "X a.k.a. Y"]:
        row = encode_row({"op": "ADD", "id": "a" * 40, "name": "N", "alias": alias})
        check.check_row(Op("32099R0001", 2, row), issues)
    warnings = [i for i in issues if "label or enumeration" in i.message]
    assert len(warnings) == 2


def test_end_date_lapses_in_as_of_views(stack: Path) -> None:
    write_oplog(
        stack / "32099R0002.csv",
        [
            make_row(
                "ADD",
                "c" * 40,
                "2099-02-01",
                name="Vessel X",
                schema="Vessel",
                listingDate="1.2.2099",
                endDate="30 April 2099",
                reason="Listed.",
            ),
        ],
    )
    assert len(replay(FRAMEWORK, as_of="2099-04-30").lapsed) == 0
    later = replay(FRAMEWORK, as_of="2099-05-01")
    assert [e.row["name"] for e in later.lapsed.values()] == ["Vessel X"]
    assert all(e.row["name"] != "Vessel X" for e in later.live.values())
    assert errors() == []


def test_missing_values_skips_carried() -> None:
    text = haystack("for: ‘Pak Yon Sik’, read: ‘Pak Yong Sik’")
    before = encode_row(
        {"name": "Pak Yon Sik", "nationality": "DPRK", "reason": "Old."}
    )
    after = encode_row(
        {"name": "Pak Yong Sik", "nationality": "DPRK", "reason": "Old."}
    )
    assert missing_values(after, text, carried=before) == []
    assert missing_values(after, text) == [("nationality", "DPRK"), ("reason", "Old.")]


def test_one_row_per_measure(stack: Path) -> None:
    write_oplog(
        stack / "32099R0002.csv",
        [
            make_row(
                "ADD",
                "d" * 40,
                "2099-02-01",
                name="Ship",
                schema="Vessel",
                measure="Asset freeze",
                reason="R.",
            ),
            make_row(
                "ADD",
                "d" * 40,
                "2099-02-01",
                name="Ship",
                schema="Vessel",
                measure="Asset freeze",
                reason="R2.",
            ),
        ],
    )
    assert any("twice in one act" in e for e in errors())


def test_empty_id_stops_validation(stack: Path) -> None:
    write_oplog(
        stack / "32099R0002.csv",
        [
            make_row("MOD", "", "2099-02-01", name="Alice Smith", reason="R."),
        ],
    )
    assert errors() == ["empty id; run `python -m tools resolve`"]


def test_migrate_adds_columns(tmp_path: Path) -> None:
    path = tmp_path / "32099R0001.csv"
    path.write_text("op,id,name,reason\nADD,abc,Foo,Bar\n", encoding="utf-8")
    rows = migrate.migrate(path)
    assert rows is not None
    assert (
        rows[0]["name"] == "Foo" and rows[0]["extra"] == "" and rows[0]["endDate"] == ""
    )
    path.write_text("op,nickname\nADD,x\n", encoding="utf-8")
    with pytest.raises(click.ClickException):
        migrate.migrate(path)
    # An empty column the contract dropped goes away.
    path.write_text("op,nickname,name\nADD,,Foo\n", encoding="utf-8")
    rows = migrate.migrate(path)
    assert rows is not None and "nickname" not in rows[0] and rows[0]["name"] == "Foo"


def test_replay_before_an_act_without_a_file(
    stack: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_oplog(
        stack / "32099R0003.csv",
        [
            make_row("DEL", BOB, "2099-03-01", recordId="2", name="Bob Jones"),
        ],
    )
    monkeypatch.setattr(replay_module, "OUT_DIR", tmp_path / "out")
    with pytest.raises(click.UsageError):
        replay(FRAMEWORK, before="32099R0002")
    meta = tmp_path / "out" / "32099R0002" / "meta.json"
    meta.parent.mkdir(parents=True)
    meta.write_text(
        json.dumps({"publication_date": "2099-02-01", "entry_into_force": []})
    )
    # The corrigendum-like act sits between the framework and 32099R0003.
    assert len(replay(FRAMEWORK, before="32099R0002").live) == 2


def test_annex_moves_and_separate_listings(stack: Path) -> None:
    # A designee listed in a second annex has its own id.
    write_oplog(
        stack / "32099R0002.csv",
        [
            make_row(
                "ADD",
                "e" * 40,
                "2099-02-01",
                annex="XV",
                name="Alice Smith",
                reason="EU.",
            ),
        ],
    )
    assert len(replay(FRAMEWORK).live) == 3
    # A MOD may move an entry to another annex, with a warning to review.
    write_oplog(
        stack / "32099R0003.csv",
        [
            make_row(
                "MOD",
                BOB,
                "2099-03-01",
                recordId="2",
                annex="XIV.B",
                name="Bob Jones",
                reason="R.",
            ),
        ],
    )
    bob = next(e for e in replay(FRAMEWORK).live.values() if e.row["id"] == BOB)
    assert bob.row["annex"] == "XIV.B" and bob.listed_published == "2099-01-01"
    issues = check.validate_framework(FRAMEWORK)
    assert [i.level for i in issues if "moves the entry" in i.message] == ["warning"]
    assert errors() == []


def test_row_as_mod_and_find(
    stack: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from click.testing import CliRunner

    monkeypatch.setattr(lookup, "OUT_DIR", tmp_path / "out")
    monkeypatch.setattr(replay_module, "OUT_DIR", tmp_path / "out")
    meta = tmp_path / "out" / "32099R0002" / "meta.json"
    meta.parent.mkdir(parents=True)
    meta.write_text(
        json.dumps(
            {"publication_date": "2099-02-01", "entry_into_force": ["2099-02-02"]}
        )
    )
    out = tmp_path / "row.csv"
    result = CliRunner().invoke(
        lookup.entry,
        [
            FRAMEWORK,
            "--annex",
            "I",
            "--record",
            "2",
            "--as-mod",
            "32099R0002",
            "--out",
            str(out),
        ],
    )
    assert result.exit_code == 0, result.output
    (row,) = common.read_oplog(out)
    assert (row["op"], row["id"], row["effectiveDate"]) == ("MOD", BOB, "2099-02-02")
    write_oplog(stack / "32099R0002.csv", [])
    result = CliRunner().invoke(
        lookup.entry,
        [FRAMEWORK, "--before", "32099R0002", "--name", "Jones, Bob"],
    )
    assert result.exit_code == 0, result.output
    assert BOB[:10] in result.output.splitlines()[0]


def test_cited_acts_with_and_without_markers() -> None:
    header = (
        "Amended by:\n"
        "►M1 | COUNCIL IMPLEMENTING REGULATION (EU) 2016/466 of 31 March 2016 | L 85 | 1 | 1.4.2016\n"
        "M2 | COUNCIL IMPLEMENTING REGULATION (EU) No 284/2014 of 21 March 2014 | L 86 | 27 | 21.3.2014\n"
        "M3 | COMMISSION REGULATION (EC) No 1957/2005 of 29 November 2005 | L 314 | 16 | 30.11.2005\n"
        "Corrected by:\n"
        "C1 | Corrigendum, OJ L 98, 14.4.2016, p. 6 (2016/466)\n"
        "▼B\n"
        "►M9 | not part of the header\n"
    )
    amended, corrected = check.cited_acts(header)
    assert amended == {"32016R0466", "32014R0284", "32005R1957"}
    assert corrected == {"32016R0466": 1}


def test_loose_matching_folds_lookalikes() -> None:
    # The act prints Ukrainian і (U+0456); the consolidation a Latin i.
    # The consolidation ends Persian names in a presentation-form alef maksura.
    text = haystack(
        "Олексiй Мозговий ¶ Name: 1: ABU 2: ZAYD 3: UMAR ¶ محمدباقر موسوﻯ", loose=True
    )
    row = encode_row(
        {"name": "Олексій Мозговий", "alias": ["ABU ZAYD UMAR", "محمدباقر موسوی"]}
    )
    assert missing_values(row, text, loose=True) == []


def test_name_parts_join_in_strict_lookups() -> None:
    text = haystack("Name: 1: MUS'AB 2: ABU-QARIN 3: na")
    row = encode_row({"name": "MUS'AB ABU-QARIN"})
    assert missing_values(row, text) == []


def test_values_printing_a_numbered_label_still_match() -> None:
    # 2026/1356 prints a game "entitled Squad 22: ZOV" in a reason.
    text = haystack("He promoted a video game, entitled Squad 22: ZOV, online.")
    row = encode_row({"reason": "He promoted a video game, entitled Squad 22: ZOV"})
    assert missing_values(row, text) == []
    assert missing_values(row, haystack("1: Squad 2: ZOV"), loose=False) != []
    # No value spans the joined text and the text as printed.
    text = haystack("He promoted Squad 22: ZOV online")
    spanning = encode_row({"name": "ZOV online He promoted"})
    assert missing_values(spanning, text) == [("name", "ZOV online He promoted")]


def test_names_printed_with_labelled_parts_still_match() -> None:
    # 747/2014 prints "Last name : ELHASSAN First name(s) : Gaffar Mohammed".
    text = haystack(
        "| 1. | Last name : ELHASSAN First name(s) : Gaffar Mohammed "
        "Alias : Gaffar Mohmed Elhassan Date of birth : 24 June 1952"
    )
    row = encode_row({"name": "ELHASSAN Gaffar Mohammed"})
    assert missing_values(row, text) == []
    loose = haystack("Last name : ELHASSAN First name(s) : Gaffar", loose=True)
    assert missing_values(encode_row({"name": "ELHASSAN Gaffar"}), loose, True) == []
    # The parts must stay in order, and only a short label may come between.
    for name in ("Gaffar Mohammed ELHASSAN", "ELHASSAN Mohammed"):
        assert missing_values(encode_row({"name": name}), text) == [("name", name)]
    text = haystack("ELHASSAN, a general, Gaffar; ELHASSAN Place of birth of: Gaffar")
    assert missing_values(encode_row({"name": "ELHASSAN Gaffar"}), text) != []
    # Only names: other values are printed as written.
    reason = encode_row({"reason": "ELHASSAN Gaffar"})
    assert missing_values(reason, haystack("ELHASSAN First name : Gaffar")) != []


# Syrian acts print each Arabic word of a name as an image in brackets beside
# its Latin word. Transcriptions leave the images out, so the brackets they
# leave behind, empty or holding only the commas printed between images, must
# not stop the Latin name from matching. Printed text is quoted from the acts.
WORD_IMAGES = [
    # One image per word (2013/363), the image in a paragraph of its own.
    ("1. | Bashar ( ¶ ) Al-Assad ( ¶ ) | Date of birth", "Bashar Al-Assad"),
    # The image inline in the same paragraph.
    ("| 1. | Bashar ( ) AL-ASSAD ( ) | President", "Bashar AL-ASSAD"),
    # Several images between printed commas (2013/363, 2013/363 R(03)).
    ("125. | Hassan ( ¶ , ¶ ) al-Sari ( ¶ ) | Born: 1953", "Hassan al-Sari"),
    (
        "15. | Hisham ( ¶ ) Ikhtiyar ( ¶ , ¶ , ¶ ) (a.k.a. Al Ikhtiyar, Bikhtiyar)",
        "Hisham Ikhtiyar (a.k.a. Al Ikhtiyar, Bikhtiyar)",
    ),
    # An image bracket just inside a closing bracket (2018/774).
    (
        "50. ‖ Tarif ( ¶ ) Akhras ( ¶ ) (a.k.a. Al Akhras ( ¶ )) ‖ Date of birth",
        "Tarif Akhras (a.k.a. Al Akhras)",
    ),
]


@pytest.mark.parametrize("printed, name", WORD_IMAGES)
def test_names_printed_beside_word_images_match(printed: str, name: str) -> None:
    row = encode_row({"name": name})
    assert missing_values(row, haystack(printed)) == []
    loose = haystack(printed, loose=True)
    assert missing_values(row, loose, loose=True) == []


@pytest.mark.parametrize(
    "printed, name",
    [
        # Brackets with printed content are not image placeholders.
        ("Maher (a.k.a. Mahir) AL-ASSAD ( )", "Maher AL-ASSAD"),
        ("Foo ( ; ) Bar", "Foo Bar"),
        ("Foo ( - ) Bar", "Foo Bar"),
        ("Account (1, 2) Bank", "Account Bank"),
        # A stray bracket is printed, not repaired (2016/1735).
        (
            "Abdul-Sattar ( ¶ (a.k.a. Abd al-Sattar) Al Sayed ( ¶ )",
            "Abdul-Sattar (a.k.a. Abd al-Sattar) Al Sayed",
        ),
        # The words stay in their printed order.
        ("Bashar ( ¶ ) Al-Assad ( ¶ )", "Al-Assad Bashar"),
    ],
)
def test_brackets_with_printed_content_stay(printed: str, name: str) -> None:
    row = encode_row({"name": name})
    assert missing_values(row, haystack(printed)) == [("name", name)]


def test_word_image_brackets_keep_the_text_as_printed() -> None:
    text = haystack("Maher (a.k.a. Mahir) AL-ASSAD ( )")
    # A value can still quote the brackets as printed.
    assert missing_values(encode_row({"name": "AL-ASSAD ( )"}), text) == []
    # No value spans the joined text and the text as printed: "AL-ASSAD" ends
    # one and "Maher" starts the other.
    spanning = encode_row({"name": "AL-ASSAD Maher"})
    assert missing_values(spanning, text) == [("name", "AL-ASSAD Maher")]


def test_run_makes_the_tools_importable(tmp_path: Path) -> None:
    from click.testing import CliRunner

    script = tmp_path / "build.py"
    out = tmp_path / "rows.csv"
    script.write_text(
        "import sys\n"
        "from pathlib import Path\n"
        "from tools.common import encode_row, write_oplog\n"
        "write_oplog(Path(sys.argv[1]), [encode_row({'op': 'ADD', 'name': 'X'})])\n"
    )
    result = CliRunner().invoke(cli, ["run", str(script), str(out)])
    assert result.exit_code == 0, result.output
    (row,) = common.read_oplog(out)
    assert row["name"] == "X"


def test_compare_defaults_to_the_latest_consolidation(
    stack: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from click.testing import CliRunner

    compared: list[tuple[str, str]] = []

    def compare(framework: str, consolidation: str) -> int:
        compared.append((framework, consolidation))
        return 0

    monkeypatch.setattr(check, "REGULATIONS_DIR", tmp_path / "regulations")
    monkeypatch.setattr(check, "latest_consolidation", lambda f: f"0{f[1:]}-20990301")
    monkeypatch.setattr(check, "compare", compare)
    assert CliRunner().invoke(cli, ["compare", FRAMEWORK]).exit_code == 0
    assert CliRunner().invoke(cli, ["compare"]).exit_code == 0
    assert compared == [(FRAMEWORK, "02099R0001-20990301")] * 2
    CliRunner().invoke(cli, ["compare", FRAMEWORK, "02099R0001-20990201"])
    assert compared[-1] == (FRAMEWORK, "02099R0001-20990201")


def test_compare_reports_deleted_names_still_printed_unless_relisted(
    stack: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    write_oplog(
        stack / "32099R0002.csv",
        [
            make_row("DEL", ALICE, "2099-02-01", recordId="1", name="Alice Smith"),
            make_row("DEL", BOB, "2099-02-01", recordId="2", name="Bob Jones"),
            make_row(
                "ADD",
                VESSEL,
                "2099-02-01",
                annex="II",
                recordId="1",
                name="Bob Jones",
                listingDate="1.2.2099",
                reason="Listed.",
            ),
        ],
    )
    consolidation = "02099R0001-20990301"
    text = "Alice Smith was listed. Bob Jones. 1.2.2099. Listed."
    fetched(tmp_path, monkeypatch, consolidation, None, text)
    assert check.compare(FRAMEWORK, consolidation) == 0
    deleted = [
        line for line in capsys.readouterr().out.splitlines() if "deleted" in line
    ]
    assert len(deleted) == 1 and "'Alice Smith'" in deleted[0]


def test_label_in_short_column_warns() -> None:
    issues: list[check.Issue] = []
    row = encode_row(
        {
            "op": "ADD",
            "id": "a" * 40,
            "name": "N",
            "nationality": "Afghan. Passport no.: D 1",
        }
    )
    check.check_row(Op("32099R0001", 2, row), issues)
    assert any("nationality holds a printed label" in i.message for i in issues)


def test_check_reports_extra_values() -> None:
    issues: list[check.Issue] = []
    row = encode_row(
        {"op": "ADD", "id": "a" * 40, "name": "N", "extra": "Airline code QD"}
    )
    check.check_row(Op("32099R0001", 2, row), issues)
    assert [i.level for i in issues if "extra" in i.message] == ["warning"]


@pytest.mark.parametrize(
    ("schema", "imo", "message"),
    [
        ("Vessel", "9051624", None),
        ("Company", "5658026", None),
        ("Company", "9051624", "ship number on a Company"),
        ("Vessel", "5658026", "company number on a Vessel"),
        ("Vessel", "1234560", "fails the IMO checksum"),
    ],
)
def test_check_imo_scheme_matches_schema(
    schema: str, imo: str, message: str | None
) -> None:
    issues: list[check.Issue] = []
    row = encode_row(
        {"op": "ADD", "id": "a" * 40, "name": "N", "schema": schema, "imoNumber": imo}
    )
    check.check_row(Op("32099R0001", 2, row), issues)
    found = [i.message for i in issues if "imoNumber" in i.message]
    assert found == [] if message is None else len(found) == 1 and message in found[0]
    text = haystack("Леонид &amp;amp;#x042D;дуардович Слуцкий; Bălţi")
    row = encode_row({"name": "Леонид Эдуардович Слуцкий"})
    assert missing_values(row, text) == []
    loose = haystack("Bălţi", loose=True)
    assert missing_values(encode_row({"name": "Bălți"}), loose, loose=True) == []


def test_cited_acts_reads_eu_prefixed_corrigenda() -> None:
    header = "C2 | Corrigendum, OJ L 007, 12.1.2018, p. 41 (2017/1509)\n"
    header += "►C7 | Corrigendum, OJ L 90164, 7.12.2023, p. 1 ((EU) 2017/1509)\n"
    assert check.cited_acts(header) == (set(), {"32017R1509": 2})


def test_rank_matches_renamed_vessels_by_imo() -> None:
    def vessel(name: str, imo: str) -> Entry:
        row = make_row("ADD", ALICE if imo == "9114555" else BOB, "2018-01-01")
        row.update(schema="Vessel", name=name, imoNumber=imo)
        return Entry(row=row, listed_published="", listed_effective="")

    live = [vessel("UL JI BONG 6", "9114555"), vessel("UL JI BONG 5", "9114543")]
    query = make_row("MOD", "", "2022-01-01", schema="Vessel")
    query.update(name="MI RIM 2", imoNumber="IMO 9114555")
    chosen = decide(rank(query, live))
    assert chosen is not None and chosen.entry.row["id"] == ALICE


def test_missing_values_finds_passages_split_by_page_breaks() -> None:
    text = haystack(" | 1. ‖ Alice ‖ First part. ‖ 1.1.2099\n | ‖ ‖ Second part. ‖")
    row = make_row("ADD", ALICE, "2099-01-01", reason="First part. Second part.")
    assert missing_values(row, text) == []
    row.update(reason="First part. Third part.")
    assert missing_values(row, text) == [("reason", "First part. Third part.")]


def test_corrected_in_place_accepts_reprinted_words() -> None:
    text = haystack("for: ‘Lyudmila Rukavishikova’, read: ‘Lyudmila Rukavishnikova’.")
    old = "Lyudmila Rukavishikova is the mother-in-law of a listed person."
    new = "Lyudmila Rukavishnikova is the mother-in-law of a listed person."
    assert check.corrected_in_place(new, old, text)
    assert not check.corrected_in_place(new.replace("listed", "known"), old, text)


def test_corrected_in_place_accepts_a_deletion() -> None:
    # 32024R1778R(01) only deletes a word, so it reprints none of its own.
    text = haystack(
        "for: ‘took part as military intelligence officers’, "
        "read: ‘took part as intelligence officers’."
    )
    old = "He took part as military intelligence officers in the attacks."
    new = "He took part as intelligence officers in the attacks."
    assert check.corrected_in_place(new, old, text)
    other = haystack("for: ‘took part as military intelligence officers’.")
    assert not check.corrected_in_place(new, old, other)
    # A cut at the start widens its window inwards: "officers of" alone,
    # printed anywhere, does not settle it.
    old = "Military officers of the GRU took part."
    new = "officers of the GRU took part."
    text = haystack("for ‘Military officers of the GRU’ read ‘officers of the GRU’")
    assert check.corrected_in_place(new, old, text)
    assert not check.corrected_in_place(
        new, old, haystack("Military … officers of a unit")
    )
    assert not check.corrected_in_place("officers", "Military officers", text)


def test_fold_applies_later_corrigenda_in_as_of_views(stack: Path) -> None:
    write_oplog(
        stack / "32099R0002R(01).csv",
        [
            make_row(
                "MOD",
                ALICE,
                "2099-02-01",
                recordId="1",
                name="Alice SMITH",
                listingDate="1.1.2099",
                reason="Listed.",
            ),
        ],
    )

    def names(state: replay_module.State) -> set[str]:
        return {e.row["name"] for e in state.live.values()}

    assert "Alice Smith" in names(replay(FRAMEWORK, as_of="2099-01-15"))
    folded = replay(FRAMEWORK, as_of="2099-01-15", fold=frozenset({"32099R0002R(01)"}))
    assert "Alice SMITH" in names(folded)


def test_misplaced_values_warn() -> None:
    row = make_row(
        "ADD",
        ALICE,
        "2099-01-01",
        schema="Company",
        name="Acme Co., Ltd",
        alias="Acme Co.; Ltd",
        innCode="7704 863782 KPP: 770401001",
        phone="10.7.2023 (registered as a small enterprise)",
        email="www.acme.example",
        notes="Physical description: tall",
        # One value holding both, as a quoted cell does.
        address='"1 Main St; 2 High St"',
    )
    issues: list[check.Issue] = []
    check.check_row(Op(FRAMEWORK, 2, row), issues)
    messages = " | ".join(i.message for i in issues if i.level == "warning")
    assert "alias holds a fragment of a name: 'Ltd'" in messages
    assert "innCode holds more than a number" in messages
    assert "phone holds a date" in messages
    assert "email holds no address" in messages
    assert "notes holds a value for appearance" in messages
    assert "address joins values the source separates" in messages


def test_well_placed_values_do_not_warn() -> None:
    row = make_row(
        "ADD",
        ALICE,
        "2099-01-01",
        schema="Company",
        name="Acme Co., Ltd",
        alias="Acme Co., Ltd",
        innCode="7704 863782",
        phone="+7 (495) 660-40-00",
        email="office@acme.example",
        notes="Associated with the Haqqani Network.",
        address="1 Main St",
    )
    issues: list[check.Issue] = []
    check.check_row(Op(FRAMEWORK, 2, row), issues)
    assert [i.message for i in issues if i.level == "warning"] == []


def test_render_keeps_text_outside_table_cells() -> None:
    # 32006R1791: a cell closed early leaves a <span> and its tail in the <tr>.
    root = html.fromstring(
        "<div><table><tr>"
        '<td><p>‘—</p></td><span class="oj-bold">in Bulgarian:</span>биологичен,’,'
        "<td>next</td></tr><tr>loose<td>cell</td></tr></table></div>"
    )
    lines = act.walk(root)
    assert lines == ["‘— in Bulgarian: биологичен,’, | next", "loose | cell"]
    assert act.ink("".join(str(t) for t in root.itertext())) == act.ink("".join(lines))


def test_images_are_extracted_and_their_readings_rendered(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 2026/1895 prints Khmer names only as embedded images.
    monkeypatch.setattr(act, "IMAGES_DIR", tmp_path / "images")
    directory = tmp_path / "32099R0002"
    directory.mkdir()
    data = base64.b64encode(b"not really a jpeg").decode()
    (directory / "body.html").write_text(
        '<div><p>Names: CHEN Di <img src="data:image/jpg;base64,'
        + data
        + '"> (Khmer)</p><p><img src="europeanflag.gif"></p></div>',
        encoding="utf-8",
    )
    act.render_text(directory)
    assert (directory / "images" / "1.jpg").read_bytes() == b"not really a jpeg"
    assert not (directory / "images" / "2.gif").exists()
    assert (directory / "text.txt").read_text() == "Names: CHEN Di (Khmer)\n"

    (tmp_path / "images").mkdir()
    readings = tmp_path / "images" / "32099R0002.csv"
    readings.write_text("image,text\n1,ឆែន ឌី\n", encoding="utf-8")
    act.render_text(directory)
    assert (directory / "text.txt").read_text() == "Names: CHEN Di ឆែន ឌី (Khmer)\n"

    readings.write_text("image,text\n2,ឆែន ឌី\n", encoding="utf-8")
    with pytest.raises(ValueError, match="no image numbered"):
        act.render_text(directory)


@pytest.mark.parametrize(
    "readings", ["image,text\n1,\n", "image,text\n1,ឆែន ឌី\n1,ឆែន\n"]
)
def test_image_readings_must_be_filled_and_unique(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, readings: str
) -> None:
    monkeypatch.setattr(act, "IMAGES_DIR", tmp_path / "images")
    (tmp_path / "images").mkdir()
    (tmp_path / "images" / "32099R0002.csv").write_text(readings, encoding="utf-8")
    directory = tmp_path / "32099R0002"
    directory.mkdir()
    data = base64.b64encode(b"jpeg").decode()
    (directory / "body.html").write_text(
        f'<p>Names: <img src="data:image/jpg;base64,{data}"></p>', encoding="utf-8"
    )
    with pytest.raises(ValueError, match="empty or repeated"):
        act.render_text(directory)


def test_name_parts_are_joined_after_unescaping() -> None:
    # An escaped colon still marks a UN name part once it is decoded.
    text = haystack("Name: 1&#58; ABU 2&#58; ZAYD")
    assert missing_values(encode_row({"name": "ABU ZAYD"}), text) == []
    assert missing_values(encode_row({"name": "1: ABU 2: ZAYD"}), text) == []


def test_spacing_lookups_stay_within_one_version_of_the_text() -> None:
    text = haystack("He promoted Squad 22: ZOV online", loose=True)
    squeezed = squeeze(text)
    # A value that differs only in spacing is found in either version.
    assert "".join(loosen("Squad ZOV on line").split()) in squeezed
    assert "".join(loosen("Squad 22 : ZOV").split()) in squeezed
    # A value that would span the joined and printed versions is not.
    assert "".join(loosen("ZOV online He promoted").split()) not in squeezed


JUDGMENT = "62099TJ0001"


def fetched(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    celex: str,
    published: str | None,
    text: str = "Annuls the listing of Bob Jones.",
) -> None:
    """Place an act in tools/out as `act` leaves it, delivered on 2099-02-01."""
    monkeypatch.setattr(check, "OUT_DIR", tmp_path / "out")
    monkeypatch.setattr(check, "REGULATIONS_DIR", tmp_path / "regulations")
    monkeypatch.setattr(replay_module, "OUT_DIR", tmp_path / "out")
    directory = tmp_path / "out" / celex
    directory.mkdir(parents=True)
    meta: dict[str, str | list[str] | None] = {
        "celex": celex,
        "document_date": "2099-02-01",
        "publication_date": published,
        "entry_into_force": [],
    }
    (directory / "meta.json").write_text(json.dumps(meta))
    (directory / "text.txt").write_text(text + "\n")


def against_act(celex: str) -> list[check.Issue]:
    issues: list[check.Issue] = []
    check.check_against_act(FRAMEWORK, celex, issues)
    return issues


def test_a_judgment_is_published_on_the_day_it_was_delivered(
    stack: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fetched(tmp_path, monkeypatch, JUDGMENT, None)
    deletion = make_row("DEL", BOB, "2099-02-01", recordId="2", name="Bob Jones")
    write_oplog(stack / f"{JUDGMENT}.csv", [deletion])
    assert [i for i in against_act(JUDGMENT) if i.level == "error"] == []


def test_a_numbered_judgment_of_a_case_is_a_judgment(
    stack: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    numbered = "62099TJ0001(01)"
    assert common.is_judgment(numbered)
    fetched(tmp_path, monkeypatch, numbered, None)
    deletion = make_row("DEL", BOB, "2099-02-01", recordId="2", name="Bob Jones")
    deletion["effectiveDate"] = "2099-04-11"
    write_oplog(stack / f"{numbered}.csv", [deletion])
    issues = check.validate_framework(FRAMEWORK) + against_act(numbered)
    assert [i for i in issues if i.level == "error"] == []


def test_a_corrigendum_or_judgment_notice_is_not_a_judgment() -> None:
    assert not common.is_judgment("32099R0001R(01)")
    # The Official Journal's notice of a judgment (TA) is not the judgment.
    assert not common.is_judgment("62099TA0001")
    assert not common.is_judgment("62099TJ0001(1)")


def test_an_act_is_published_in_the_official_journal(
    stack: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fetched(tmp_path, monkeypatch, "32099R0002", "2099-02-03")
    deletion = make_row("DEL", BOB, "2099-02-01", recordId="2", name="Bob Jones")
    write_oplog(stack / "32099R0002.csv", [deletion])
    found = [i.message for i in against_act("32099R0002") if i.level == "error"]
    assert found == ["publishedDate 2099-02-01 is not CELLAR's 2099-02-03"]


def test_a_judgment_takes_effect_after_it_is_delivered(
    stack: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fetched(tmp_path, monkeypatch, JUDGMENT, None)
    deletion = make_row("DEL", BOB, "2099-02-01", recordId="2", name="Bob Jones")
    deletion["effectiveDate"] = "2099-04-11"
    write_oplog(stack / f"{JUDGMENT}.csv", [deletion])
    issues = check.validate_framework(FRAMEWORK) + against_act(JUDGMENT)
    assert [i for i in issues if "effectiveDate" in i.message] == []


def test_a_judgment_does_not_take_effect_when_delivered(
    stack: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fetched(tmp_path, monkeypatch, JUDGMENT, None)
    deletion = make_row("DEL", BOB, "2099-02-01", recordId="2", name="Bob Jones")
    write_oplog(stack / f"{JUDGMENT}.csv", [deletion])
    issues = check.validate_framework(FRAMEWORK) + against_act(JUDGMENT)
    found = [(i.level, i.message) for i in issues if "effectiveDate" in i.message]
    assert found == [("warning", "effectiveDate 2099-02-01 is not after the judgment")]


def test_a_judgment_names_the_designee_it_annuls(
    stack: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fetched(
        tmp_path, monkeypatch, JUDGMENT, None, "Annuls the listing of Mr BOB JONES."
    )
    deletion = make_row("DEL", BOB, "2099-02-01", recordId="2", name="Bob Jones")
    deletion["effectiveDate"] = "2099-04-11"
    write_oplog(stack / f"{JUDGMENT}.csv", [deletion])
    assert against_act(JUDGMENT) == []


def test_a_judgment_that_does_not_name_the_designee_warns(
    stack: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fetched(tmp_path, monkeypatch, JUDGMENT, None, "Annuls the listing of Mr Smith.")
    deletion = make_row("DEL", BOB, "2099-02-01", recordId="2", name="Bob Jones")
    deletion["effectiveDate"] = "2099-04-11"
    write_oplog(stack / f"{JUDGMENT}.csv", [deletion])
    found = [(i.level, i.message) for i in against_act(JUDGMENT)]
    assert found == [
        (
            "warning",
            "name not in the judgment: 'Bob Jones'; "
            "check that it annuls this designation",
        )
    ]


def test_a_suspension_carries_the_entry_as_it_stands_that_evening(
    stack: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # As 2015/1948 suspends entries that 2015/1949 renames the same day: the
    # SUS carries the renamed entry, whose name the suspending act never prints.
    fetched(
        tmp_path,
        monkeypatch,
        "32099R0002",
        "2099-02-01",
        "The measures insofar as they apply to the persons in Annex IV shall be "
        "suspended. Annex IV: Bob Jones.",
    )
    suspension = make_row("SUS", BOB, "2099-02-01", recordId="2", name="Robert Jones")
    write_oplog(stack / "32099R0002.csv", [suspension])
    renamed = make_row(
        "MOD",
        BOB,
        "2099-02-01",
        recordId="2",
        name="Robert Jones",
        birthDate="2.2.1960",
        listingDate="1.1.2099",
        reason="Listed.",
    )
    write_oplog(stack / "32099R0003.csv", [renamed])
    assert [i for i in against_act("32099R0002") if i.level == "error"] == []
    assert errors() == []

    suspension["name"] = "Bobby Jones"
    write_oplog(stack / "32099R0002.csv", [suspension])
    found = [i.message for i in against_act("32099R0002") if i.level == "error"]
    assert found == ["name not in the act: 'Bobby Jones'"]
