import json
from copy import deepcopy
from pathlib import Path
from typing import Any

from followthemoney.dataset import Version
from nomenklatura.judgement import Judgement
from nomenklatura.resolver import Resolver
from nomenklatura.store.memory import MemoryStore

from zavod.archive import DELTA_EXPORT_FILE, DELTA_INDEX_FILE, dataset_artifact_path
from zavod.entity import Entity
from zavod.exporters import export_dataset
from zavod.meta import Dataset
from zavod.publish import publish_dataset
from zavod.runtime.delta import HashDelta
from zavod.runtime.manifest import Manifest
from zavod.store import Store

ENTITY_A = {"id": "EA", "schema": "Person", "properties": {"name": ["Alice"]}}
ENTITY_B = {"id": "EB", "schema": "Person", "properties": {"name": ["Bob"]}}
ENTITY_C = {"id": "EC", "schema": "Person", "properties": {"name": ["Carl"]}}
ENTITY_CX = {
    "id": "ECX",
    "schema": "Person",
    "properties": {"name": ["Carl Sagan", "CHARLIE"]},
}
ENTITY_D = {"id": "ED", "schema": "Person", "properties": {"name": ["Dory"]}}


def _assert_delta_index_matches_expected(path: Path, expected_versions: list[str]):
    index = json.loads(path.read_text())

    # Check the "versions" key
    assert len(index["versions"]) == len(expected_versions)
    for version in expected_versions:
        assert version in index["versions"], version
        version_url = index["versions"][version]
        assert version_url.startswith("https://")
        assert f"{version}/{DELTA_EXPORT_FILE}" in version_url

    # Test the "version_list" key, which should be equivalent to "versions"
    assert index["unstable"]["version_list"][0]["url"].startswith(
        "https://data.opensanctions.org/artifacts/"
    )
    version_list_versions = [v["version"] for v in index["unstable"]["version_list"]]
    # All the versions in the dict are also in the list
    assert set(version_list_versions) == set(expected_versions)
    # The list is (reverse) sorted
    assert version_list_versions == sorted(version_list_versions, reverse=True)


def test_delta_exporter(testdataset1: Dataset, resolver: Resolver):
    testdataset1.exports = {DELTA_EXPORT_FILE}

    def e(data: dict[str, Any]) -> Entity:
        return resolver.apply(Entity.from_data(testdataset1, data))

    def artifact(version: Version, name: str) -> Path:
        return dataset_artifact_path(testdataset1.name, version, name)

    def store(*entities: dict[str, Any]) -> Store:
        store: MemoryStore[Dataset, Entity] = MemoryStore(testdataset1, resolver)
        store.entity_class = Entity
        writer = store.writer()
        for data in entities:
            writer.add_entity(e(data))
        writer.flush()
        return store

    version = Version.new("aaa")
    Manifest.create(testdataset1, version)
    store1 = store(ENTITY_B, ENTITY_C, ENTITY_CX, ENTITY_D)
    assert len(list(store1.view(testdataset1).entities())) == 4
    export_dataset(testdataset1, version, store1)

    assert artifact(version, DELTA_EXPORT_FILE).exists()
    with open(artifact(version, DELTA_EXPORT_FILE)) as fh:
        objects = [json.loads(line) for line in fh]
        assert len(objects) == 4, objects
        for data in objects:
            assert data["op"] == "ADD"

    expected_versions = [str(version)]
    _assert_delta_index_matches_expected(
        artifact(version, DELTA_INDEX_FILE), expected_versions
    )

    publish_dataset(testdataset1, version)

    version2 = Version.new("bbb")
    Manifest.create(testdataset1, version2)
    changed = deepcopy(ENTITY_C)
    changed["properties"] = {"name": ["Charlie"]}
    export_dataset(
        testdataset1, version2, store(ENTITY_A, ENTITY_B, changed, ENTITY_CX)
    )
    assert artifact(version2, DELTA_EXPORT_FILE).exists()
    with open(artifact(version2, DELTA_EXPORT_FILE)) as fh:
        objects = [json.loads(line) for line in fh]
        assert len(objects) == 3, [o["entity"]["id"] for o in objects]
        for data in objects:
            if data["entity"]["id"] == "EC":
                assert data["op"] == "MOD"
            if data["entity"]["id"] == "EA":
                assert data["op"] == "ADD"
            if data["entity"]["id"] == "ED":
                assert data["op"] == "DEL"
    expected_versions.append(str(version2))
    _assert_delta_index_matches_expected(
        artifact(version2, DELTA_INDEX_FILE), expected_versions
    )

    # Round 3: check that the delta exporter can handle resolver changes
    publish_dataset(testdataset1, version2)
    version3 = Version.new("ccc")
    Manifest.create(testdataset1, version3)
    canon_id = resolver.decide("EC", "ECX", Judgement.POSITIVE)
    export_dataset(
        testdataset1, version3, store(ENTITY_A, ENTITY_B, changed, ENTITY_CX)
    )
    assert artifact(version3, DELTA_EXPORT_FILE).exists()
    with open(artifact(version3, DELTA_EXPORT_FILE)) as fh:
        objects = [json.loads(line) for line in fh]
        assert len(objects) == 3, [o["entity"]["id"] for o in objects]
        for data in objects:
            if data["entity"]["id"] == canon_id.id:
                assert data["op"] == "ADD"
                assert "Charlie" in data["entity"]["properties"]["name"]
                assert "Carl Sagan" in data["entity"]["properties"]["name"]
                # CHARLIE should have been consolidated into Charlie
                assert len(data["entity"]["properties"]["name"]) == 2, data
            if data["entity"]["id"] == "EC":
                assert data["op"] == "DEL"
            if data["entity"]["id"] == "ECX":
                assert data["op"] == "DEL"
    expected_versions.append(str(version3))
    _assert_delta_index_matches_expected(
        artifact(version3, DELTA_INDEX_FILE), expected_versions
    )


def test_hash_delta_tracks_datasets_and_referents(testdataset1: Dataset) -> None:
    def make_entity(datasets: set[str], referents: set[str]) -> Entity:
        entity = Entity.from_data(
            testdataset1,
            {
                "schema": "Person",
                "id": "TD1",
                "properties": {"name": ["Test Delta"]},
            },
        )
        entity.datasets = set(datasets)
        entity.referents = set(referents)
        entity.last_seen = "2026-01-01"
        return entity

    # Run 1: initial version, entity is added.
    v1 = Version.new("d1")
    Manifest.create(testdataset1, v1)
    hd1 = HashDelta(testdataset1, v1)
    hd1.backfill()
    assert hd1.feed(make_entity({"ds_a"}, {"ref_1"})) == []
    ops1 = hd1.flush()
    hd1.close()
    assert ("ADD", "TD1") in [(op, e.id) for op, e in ops1]
    publish_dataset(testdataset1, v1)

    # Run 2: same datasets/referents, different last_seen -> no change.
    v2 = Version.new("d2")
    Manifest.create(testdataset1, v2)
    hd2 = HashDelta(testdataset1, v2)
    hd2.backfill()
    e2 = make_entity({"ds_a"}, {"ref_1"})
    e2.last_seen = "2099-12-31"
    assert hd2.feed(e2) == []
    ops2 = hd2.flush()
    hd2.close()
    assert ops2 == []
    publish_dataset(testdataset1, v2)

    # Run 3: added dataset, identical id/schema/properties -> MOD.
    v3 = Version.new("d3")
    Manifest.create(testdataset1, v3)
    hd3 = HashDelta(testdataset1, v3)
    hd3.backfill()
    assert hd3.feed(make_entity({"ds_a", "ds_b"}, {"ref_1"})) == []
    ops3 = hd3.flush()
    hd3.close()
    assert ("MOD", "TD1") in [(op, e.id) for op, e in ops3]
    publish_dataset(testdataset1, v3)

    # Run 4: removed dataset, identical id/schema/properties -> MOD.
    v4 = Version.new("d4")
    Manifest.create(testdataset1, v4)
    hd4 = HashDelta(testdataset1, v4)
    hd4.backfill()
    assert hd4.feed(make_entity({"ds_a"}, {"ref_1"})) == []
    ops4 = hd4.flush()
    hd4.close()
    assert ("MOD", "TD1") in [(op, e.id) for op, e in ops4]
    publish_dataset(testdataset1, v4)

    # Run 5: added referent, identical id/schema/properties -> MOD.
    v5 = Version.new("d5")
    Manifest.create(testdataset1, v5)
    hd5 = HashDelta(testdataset1, v5)
    hd5.backfill()
    assert hd5.feed(make_entity({"ds_a"}, {"ref_1", "ref_2"})) == []
    ops5 = hd5.flush()
    hd5.close()
    assert ("MOD", "TD1") in [(op, e.id) for op, e in ops5]
