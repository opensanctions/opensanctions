import pytest
from followthemoney import Statement
from followthemoney.dataset import Version

from zavod.entity import Entity
from zavod.meta import Dataset
from zavod.runtime.delta import HashDelta
from zavod.runtime.manifest import Manifest


def _entity(dataset: Dataset, *datasets: str) -> Entity:
    """A Person with the same properties, sourced from the given datasets."""
    entity = Entity(dataset, {"id": "EA", "schema": "Person"})
    for name in datasets:
        entity.add_statement(
            Statement(
                entity_id="EA",
                prop="name",
                schema="Person",
                value="Alice",
                dataset=name,
            )
        )
    return entity


def _delta(
    dataset: Dataset,
    version: Version,
    entities: list[Entity],
    monkeypatch: pytest.MonkeyPatch,
    prev_version: Version | None = None,
) -> list[tuple[str, Entity]]:
    monkeypatch.setattr(
        "zavod.runtime.delta.get_last_successful_version",
        lambda _name: prev_version,
    )
    Manifest.create(dataset, version)
    delta = HashDelta(dataset, version)
    try:
        delta.backfill()
        ops: list[tuple[str, Entity]] = []
        for entity in entities:
            ops.extend(delta.feed(entity))
        ops.extend(delta.flush())
        return ops
    finally:
        delta.close()


def test_hash_delta_dataset_added_emits_mod_op(
    testdataset1: Dataset, monkeypatch: pytest.MonkeyPatch
):
    version1 = Version.new("aaa")
    _delta(testdataset1, version1, [_entity(testdataset1, "ds_a")], monkeypatch)

    version2 = Version.new("bbb")
    entity = _entity(testdataset1, "ds_a", "ds_b")
    ops = _delta(testdataset1, version2, [entity], monkeypatch, prev_version=version1)
    assert ops == [("MOD", entity)]


def test_hash_delta_dataset_removed_emits_mod_op(
    testdataset1: Dataset, monkeypatch: pytest.MonkeyPatch
):
    version1 = Version.new("aaa")
    _delta(
        testdataset1,
        version1,
        [_entity(testdataset1, "ds_a", "ds_b")],
        monkeypatch,
    )

    version2 = Version.new("bbb")
    entity = _entity(testdataset1, "ds_a")
    ops = _delta(testdataset1, version2, [entity], monkeypatch, prev_version=version1)
    assert ops == [("MOD", entity)]


def test_hash_delta_dataset_order_does_not_emit_mod_op(
    testdataset1: Dataset, monkeypatch: pytest.MonkeyPatch
):
    version1 = Version.new("aaa")
    _delta(
        testdataset1,
        version1,
        [_entity(testdataset1, "ds_a", "ds_b")],
        monkeypatch,
    )

    version2 = Version.new("bbb")
    entity = _entity(testdataset1, "ds_b", "ds_a")
    ops = _delta(testdataset1, version2, [entity], monkeypatch, prev_version=version1)
    assert ops == []
