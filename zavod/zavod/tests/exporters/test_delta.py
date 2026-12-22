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
        objects = [json.loads(line) for line in fh.readlines()]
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
        objects = [json.loads(line) for line in fh.readlines()]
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
        objects = [json.loads(line) for line in fh.readlines()]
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


def test_delta_exporter_metadata_changes(testdataset1: Dataset, resolver: Resolver):
    testdataset1.exports = {DELTA_EXPORT_FILE}

    def artifact(version: Version, name: str) -> Path:
        return dataset_artifact_path(testdataset1.name, version, name)

    def entity(entity_id: str, name: str, source_dataset: str) -> Entity:
        result = Entity.from_data(
            testdataset1,
            {
                "id": entity_id,
                "schema": "Person",
                "properties": {"name": [name]},
            },
        )
        name_prop = result.schema.get("name")
        assert name_prop is not None
        # The duplicate property value preserves properties while adding a
        # distinct statement dataset to the serialized entity metadata.
        result.unsafe_add(name_prop, name, dataset=source_dataset, cleaned=True)
        return resolver.apply(result)

    def store(source_dataset: str) -> Store:
        result: MemoryStore[Dataset, Entity] = MemoryStore(testdataset1, resolver)
        result.entity_class = Entity
        writer = result.writer()
        writer.add_entity(entity("ED", "Dataset member", source_dataset))
        writer.add_entity(entity("ER", "Referent member", "stable-source"))
        writer.flush()
        return result

    identifier = resolver.decide("ER", "referent-a", Judgement.POSITIVE, user="test")
    version = Version.new("aaa")
    Manifest.create(testdataset1, version)
    export_dataset(testdataset1, version, store("source-a"))
    publish_dataset(testdataset1, version)

    resolver.decide("ER", "referent-b", Judgement.POSITIVE, user="test")
    version2 = Version.new("bbb")
    Manifest.create(testdataset1, version2)
    export_dataset(testdataset1, version2, store("source-b"))

    with open(artifact(version2, DELTA_EXPORT_FILE)) as fh:
        objects = [json.loads(line) for line in fh.readlines()]

    assert len(objects) == 2, objects
    by_id = {data["entity"]["id"]: data for data in objects}
    assert by_id["ED"]["op"] == "MOD"
    assert by_id[identifier.id]["op"] == "MOD"
    assert by_id["ED"]["entity"]["properties"] == {"name": ["Dataset member"]}
    assert "source-b" in by_id["ED"]["entity"]["datasets"]
    assert "source-a" not in by_id["ED"]["entity"]["datasets"]
    assert by_id[identifier.id]["entity"]["properties"] == {"name": ["Referent member"]}
    assert "referent-a" in by_id[identifier.id]["entity"]["referents"]
    assert "referent-b" in by_id[identifier.id]["entity"]["referents"]
