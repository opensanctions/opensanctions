from typing import Any, cast

from rigour.territories import get_territory

from nomenklatura.wikidata import Claim, Item, WikidataClient
from nomenklatura.wikidata.lang import LangText

from zavod import settings
from zavod.tests.util import make_context
from zavod.meta import Dataset
from zavod.shed.wikidata.country import (
    current_territory_qids,
    is_historical_country,
    item_countries,
)
from zavod.shed.wikidata.position import (
    position_types,
    wikidata_position,
    wikidata_occupancy,
)
from zavod.stateful.model import position_table
from zavod.stateful.positions import categorise


class StubClient:
    """Offline WikidataClient stand-in: ancestor/traversal lookups only find
    the fixture items passed in, so items are exactly what their JSON says."""

    reference_time = settings.RUN_TIME

    def __init__(self, items: dict[str, dict] | None = None):
        self._items = items or {}

    def fetch_item(self, qid: str, modified_at: Any = None) -> Item | None:
        data = self._items.get(qid)
        if data is None:
            return None
        return Item(cast(WikidataClient, self), dict(data))

    def get_label(self, qid: str) -> LangText:
        return LangText(qid)


def make_item(client: StubClient, qid: str, label: str, claims: list[dict]) -> Item:
    data = {
        "id": qid,
        "labels": {"en": {"language": "en", "value": label}},
        "claims": {},
    }
    for idx, claim in enumerate(claims):
        data["claims"].setdefault(claim["prop"], []).append(
            {
                "id": f"{qid}${idx}",
                "rank": "normal",
                "mainsnak": {
                    "snaktype": "value",
                    "property": claim["prop"],
                    "datatype": "wikibase-item",
                    "datavalue": {
                        "type": "wikibase-entityid",
                        "value": {"id": claim["qid"]},
                    },
                },
                "qualifiers": claim.get("qualifiers", {}),
            }
        )
    return Item(cast(WikidataClient, client), data)


def interpol_sg_item(client: StubClient) -> Item:
    # Modeled on Q111170012 post-enrichment, with a junk headquarters P17
    # thrown in (the FIFA-president pattern):
    return make_item(
        client,
        "Q111170012",
        "Secretary General of Interpol",
        [
            {"prop": "P31", "qid": "Q4164871"},  # position
            {"prop": "P2389", "qid": "Q8475"},  # Interpol
            {"prop": "P17", "qid": "Q39"},  # Switzerland (junk)
        ],
    )


def test_igo_position_enrolls_for_review(testdataset1: Dataset, zavod_db):
    context = make_context(testdataset1)
    categorise.cache_clear()
    client = StubClient()

    item = interpol_sg_item(client)
    position = wikidata_position(context, cast(WikidataClient, client), item)
    # Unreviewed international-body positions don't ship...
    assert position is None
    # ...but they enroll in the review DB as undecided, with the registry
    # country instead of the junk P17:
    [row] = context.db.execute(position_table.select()).fetchall()
    assert row.entity_id == "Q111170012"
    assert row.is_pep is None
    assert row.countries == ["zz"]
    assert "gov.igo" in row.topics
    context.close()


def test_igo_position_accepted_after_review(testdataset1: Dataset, zavod_db):
    context = make_context(testdataset1)
    categorise.cache_clear()
    client = StubClient()

    item = interpol_sg_item(client)
    assert wikidata_position(context, cast(WikidataClient, client), item) is None
    context.db.execute(
        position_table.update()
        .where(position_table.c.entity_id == "Q111170012")
        .values(is_pep=True)
    )
    categorise.cache_clear()

    position = wikidata_position(context, cast(WikidataClient, client), item)
    assert position is not None
    assert position.get("country") == ["zz"]
    assert "gov.igo" in position.get("topics")
    # The junk P17 must not surface anywhere:
    assert position.get("subnationalArea") == []
    context.close()


def test_db_is_pep_rescues_countryless_position(testdataset1: Dataset, zavod_db):
    """A reviewed is_pep=True row bypasses the country gate even without a
    registry hit — the manual rescue channel."""
    context = make_context(testdataset1)
    categorise.cache_clear()
    client = StubClient()

    item = make_item(
        client,
        "Q999999",
        "Some orphaned office",
        [{"prop": "P31", "qid": "Q4164871"}],
    )
    # Without a DB verdict, the country gate drops it entirely — it never
    # even enrolls for review:
    assert wikidata_position(context, cast(WikidataClient, client), item) is None
    assert context.db.execute(position_table.select()).fetchall() == []

    context.db.execute(
        position_table.insert().values(
            entity_id="Q999999",
            caption="Some orphaned office",
            countries=[],
            topics=[],
            dataset=testdataset1.name,
            created_at=settings.RUN_TIME,
            is_pep=True,
        )
    )
    categorise.cache_clear()
    position = wikidata_position(context, cast(WikidataClient, client), item)
    assert position is not None
    assert position.get("country") == []
    context.close()


def test_historical_claim_does_not_kill_position(testdataset1: Dataset, zavod_db):
    """A stale jurisdiction next to a current one contributes nothing —
    it must not drop the whole position."""
    context = make_context(testdataset1)
    categorise.cache_clear()
    client = StubClient(items={"Q159": {"id": "Q159", "claims": {}}})

    item = make_item(
        client,
        "Q888888",
        "Governor of Testov Oblast",
        [
            {"prop": "P31", "qid": "Q132050"},  # governor (role.pep)
            {"prop": "P1001", "qid": "Q15180"},  # Soviet Union (historical)
            {"prop": "P1001", "qid": "Q159"},  # Russia
        ],
    )
    position = wikidata_position(context, cast(WikidataClient, client), item)
    assert position is not None
    assert position.get("country") == ["ru"]
    context.close()


def test_igo_occupancy_infers_no_person_country(testdataset1: Dataset):
    context = make_context(testdataset1)
    client = StubClient()

    person = context.make("Person")
    person.id = "test-person"

    claim_data = {
        "id": "x$1",
        "rank": "normal",
        "mainsnak": {
            "snaktype": "value",
            "property": "P39",
            "datatype": "wikibase-item",
            "datavalue": {"type": "wikibase-entityid", "value": {"id": "Q111170012"}},
        },
        "qualifiers": {
            "P580": [
                {
                    "snaktype": "value",
                    "property": "P580",
                    "datatype": "time",
                    "datavalue": {
                        "type": "time",
                        "value": {
                            "time": "+2020-01-01T00:00:00Z",
                            "precision": 11,
                            "calendarmodel": "http://www.wikidata.org/entity/Q1985727",
                        },
                    },
                }
            ]
        },
    }
    from nomenklatura.wikidata.model import Claim

    claim = Claim(cast(WikidataClient, client), claim_data, "P39")

    igo_position = context.make("Position")
    igo_position.id = "wd-igo-pos"
    igo_position.add("name", "Secretary General of Interpol")
    igo_position.add("country", "zz")
    igo_position.add("topics", "gov.igo")
    occupancy = wikidata_occupancy(context, person, igo_position, claim)
    assert occupancy is not None
    assert person.get("country") == []

    national_position = context.make("Position")
    national_position.id = "wd-national-pos"
    national_position.add("name", "Minister of Tests")
    national_position.add("country", "de")
    national_position.add("topics", "gov.national")
    occupancy = wikidata_occupancy(context, person, national_position, claim)
    assert occupancy is not None
    assert person.get("country") == ["de"]
    context.close()


def polity_item(
    client: StubClient, qid: str, type_qid: str, dissolved: str | None = None
) -> Item:
    item = make_item(client, qid, qid, [{"prop": "P31", "qid": type_qid}])
    if dissolved is not None:
        snak = {
            "snaktype": "value",
            "property": "P576",
            "datatype": "time",
            "datavalue": {
                "type": "time",
                "value": {
                    "time": f"+{dissolved}T00:00:00Z",
                    "precision": 11,
                    "calendarmodel": "http://www.wikidata.org/entity/Q1985727",
                },
            },
        }
        data = {"id": f"{qid}$end", "rank": "normal", "mainsnak": snak}
        item.claims.append(Claim(cast(WikidataClient, client), data, "P576"))
    return item


def stub_with(items: list[Item]) -> WikidataClient:
    client = StubClient()
    by_qid = {item.id: item for item in items}
    client.fetch_item = lambda qid, modified_at=None: by_qid.get(qid)  # type: ignore[method-assign]
    return cast(WikidataClient, client)


def test_is_historical_country() -> None:
    stub = StubClient()
    client = stub_with(
        [
            polity_item(stub, "Q7318", "Q3024240", "1945-05-23"),
            polity_item(stub, "Q131404661", "Q3024240", "2024-12-08"),
            polity_item(stub, "Q13474305", "Q3024240"),
            polity_item(stub, "Q55", "Q6256"),
        ]
    )
    # rigour's flag alone:
    assert is_historical_country(client, "Q15180")
    # Wikidata type and end date:
    assert is_historical_country(client, "Q7318")
    assert not is_historical_country(client, "Q55")
    # Ended after the cutoff, or undated:
    assert not is_historical_country(client, "Q131404661")
    assert not is_historical_country(client, "Q13474305")
    assert not is_historical_country(client, "Q183")


def test_item_countries_skips_historical_polities() -> None:
    stub = StubClient()
    position = make_item(
        stub, "Q1", "Reich Minister", [{"prop": "P17", "qid": "Q7318"}]
    )
    client = stub_with([polity_item(stub, "Q7318", "Q3024240", "1945-05-23"), position])
    assert item_countries(client, "Q1") == set()
    # Direct lookups map to the current territory:
    assert [c.text for c in item_countries(client, "Q7318")] == ["de"]


def test_current_territory_qids() -> None:
    stub = StubClient()
    client = stub_with(
        [
            polity_item(stub, "Q7318", "Q3024240", "1945-05-23"),
            polity_item(stub, "Q43287", "Q3024240", "1918-11-09"),
            polity_item(stub, "Q713750", "Q3024240", "1990-10-03"),
            polity_item(stub, "Q159631", "Q3024240", "1918-11-30"),
            polity_item(stub, "Q55", "Q6256"),
            polity_item(stub, "Q131404661", "Q3024240", "2024-12-08"),
        ]
    )
    assert current_territory_qids(client, get_territory("de")) == ["Q183"]
    assert "Q55" in current_territory_qids(client, get_territory("nl"))
    assert "Q131404661" in current_territory_qids(client, get_territory("sy"))


def test_class_level_exclude_enrolls_for_review(
    testdataset1: Dataset, zavod_db
) -> None:
    """An ancestor class's own P31 to an excluded class must not drop its
    offices, which instead enroll as non-PEP review rows."""
    context = make_context(testdataset1)
    categorise.cache_clear()
    stub = StubClient()

    country = make_item(stub, "Q39", "Switzerland", [])
    office_class = make_item(
        stub,
        "Q1000100",
        "Test office class",
        [
            {"prop": "P31", "qid": "Q4164871"},  # position
            {"prop": "P31", "qid": "Q3320743"},  # title of honor
        ],
    )
    item = make_item(
        stub,
        "Q1000001",
        "Test office",
        [
            {"prop": "P31", "qid": "Q1000100"},
            {"prop": "P17", "qid": "Q39"},
        ],
    )
    client = stub_with([country, office_class, item])
    # `Item.types` fetches ancestors through `item.client`, so point the fixture
    # at the same stub client `wikidata_position` is given:
    item.client = client

    assert "Q3320743" in item.types
    assert wikidata_position(context, client, item) is None
    [row] = context.db.execute(position_table.select()).fetchall()
    assert row.entity_id == "Q1000001"
    assert row.is_pep is False
    context.close()


def test_subclass_exclude_still_drops_position(testdataset1: Dataset, zavod_db) -> None:
    """An exclude reached through P31 and then P279 above a direct target still
    drops the office entirely, without a review row."""
    context = make_context(testdataset1)
    categorise.cache_clear()
    stub = StubClient()

    country = make_item(stub, "Q39", "Switzerland", [])
    office_class = make_item(
        stub,
        "Q1000200",
        "Test subclass of a title of honor",
        [{"prop": "P279", "qid": "Q3320743"}],  # title of honor
    )
    item = make_item(
        stub,
        "Q1000002",
        "Test office with an excluded superclass",
        [
            {"prop": "P31", "qid": "Q1000200"},
            {"prop": "P31", "qid": "Q4164871"},  # position
            {"prop": "P17", "qid": "Q39"},
        ],
    )
    client = stub_with([country, office_class, item])
    item.client = client

    # The exclude is only reachable through P31 then P279, and position basics
    # still pass, so the exclude gate is what drops the office:
    assert "Q3320743" in item.types
    assert "Q3320743" in position_types(client, item)
    assert wikidata_position(context, client, item) is None
    assert context.db.execute(position_table.select()).fetchall() == []
    context.close()


def test_class_level_allow_survives_class_level_exclude(
    testdataset1: Dataset, zavod_db
) -> None:
    """An allow type inherited through a class's P31 still wins over an
    exclude, and elective office grants role.pep, so the office is returned and
    its review row is PEP."""
    context = make_context(testdataset1)
    categorise.cache_clear()
    stub = StubClient()

    country = make_item(stub, "Q39", "Switzerland", [])
    office_class = make_item(
        stub,
        "Q1000300",
        "Test bishop-like class",
        [
            {"prop": "P31", "qid": "Q17279032"},  # elective office
            {"prop": "P279", "qid": "Q3320743"},  # title of honor
        ],
    )
    item = make_item(
        stub,
        "Q1000003",
        "Test bishop office",
        [
            {"prop": "P31", "qid": "Q1000300"},
            {"prop": "P17", "qid": "Q39"},
        ],
    )
    client = stub_with([country, office_class, item])
    item.client = client

    # Elective office reaches the office only through the class's P31:
    assert "Q17279032" in item.types
    assert "Q17279032" not in position_types(client, item)
    assert "Q3320743" in position_types(client, item)

    position = wikidata_position(context, client, item)
    assert position is not None
    [row] = context.db.execute(position_table.select()).fetchall()
    assert row.entity_id == "Q1000003"
    assert row.is_pep is True
    context.close()


def test_position_types_closure() -> None:
    """`position_types` follows P279 above direct targets only, terminates on
    P279 cycles, and skips ended claims."""
    stub = StubClient()

    class_a = make_item(
        stub,
        "Q1000400",
        "Test class A",
        [
            {"prop": "P31", "qid": "Q1000402"},  # class-level P31
            {"prop": "P279", "qid": "Q1000401"},  # class B
        ],
    )
    class_b = make_item(
        stub,
        "Q1000401",
        "Test class B",
        [{"prop": "P279", "qid": "Q1000400"}],  # cycle back to class A
    )
    item = make_item(
        stub,
        "Q1000004",
        "Test cyclic office",
        [
            {"prop": "P31", "qid": "Q1000400"},
            {
                "prop": "P31",
                "qid": "Q1000403",
                "qualifiers": {
                    "P582": [
                        {
                            "snaktype": "value",
                            "property": "P582",
                            "datatype": "time",
                            "datavalue": {
                                "type": "time",
                                "value": {
                                    "time": "+2000-01-01T00:00:00Z",
                                    "precision": 11,
                                    "calendarmodel": "http://www.wikidata.org/entity/Q1985727",
                                },
                            },
                        }
                    ]
                },
            },
        ],
    )
    client = stub_with([class_a, class_b, item])
    item.client = client

    types = item.types
    assert "Q1000402" in types  # the class-level P31 reaches Item.types
    assert "Q1000403" not in types  # the ended claim does not

    result = position_types(client, item)
    assert result == {"Q1000004", "Q1000400", "Q1000401"}


def test_position_types_depth_limit() -> None:
    """`position_types` reaches ancestors six hops from the item and does not
    follow the parents of the sixth."""
    stub = StubClient()
    chain = [
        make_item(
            stub,
            f"Q{n}",
            f"Test link {n}",
            [{"prop": "P279", "qid": f"Q{n + 1}"}],
        )
        for n in range(1000500, 1000508)
    ]

    result = position_types(stub_with(chain), chain[0])
    # The item plus hops one to six; the seventh hop is out of reach:
    assert result == {f"Q{n}" for n in range(1000500, 1000507)}
