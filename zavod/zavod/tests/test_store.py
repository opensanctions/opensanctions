import pytest
from nomenklatura import Judgement, Resolver

from zavod import settings
from zavod.integration import get_dataset_linker
from zavod.meta import Dataset
from zavod.crawl import crawl_dataset
from zavod.entity import Entity
from zavod.store import RedbLakeStore, get_store
from zavod.tests.util import get_manifest


@pytest.mark.parametrize("backend", ["duckdb", "redb"])
def test_store_access(
    testdataset1: Dataset, monkeypatch: pytest.MonkeyPatch, backend: str
) -> None:
    monkeypatch.setattr(settings, "STORE_BACKEND", backend)
    linker = get_dataset_linker(testdataset1)
    crawl_dataset(testdataset1, settings.RUN_VERSION)
    manifest = get_manifest(testdataset1)
    store = get_store(manifest, linker)
    view = store.default_view(external=True)
    assert len(list(view.entities())) > 5, list(view.entities())
    entity = view.get_entity("osv-john-doe")
    assert entity is not None, entity
    assert entity.id == "osv-john-doe"
    store.close()

    store = get_store(manifest, linker)
    view2 = store.view(testdataset1, external=False)
    entity = view2.get_entity("osv-john-doe")
    assert entity is not None, entity
    assert entity.id == "osv-john-doe"
    assert entity.schema.name == "Person"
    # assert entity.external is False
    assert entity.last_change == settings.RUN_TIME_ISO
    assert entity.first_seen == settings.RUN_TIME_ISO
    assert entity.last_seen == settings.RUN_TIME_ISO
    view2.store.close()


def test_redb_live_view(
    testdataset1: Dataset, resolver: Resolver[Entity], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A pinned source graph follows decisions made after opening the store."""
    monkeypatch.setattr(settings, "STORE_BACKEND", "redb")
    crawl_dataset(testdataset1, settings.RUN_VERSION)
    store = get_store(get_manifest(testdataset1), resolver.linker)
    assert isinstance(store, RedbLakeStore)
    assert store.pool is resolver.linker.pool
    view = store.default_view()
    try:
        before = {e.id for e in view.entities()}
        a, b = "osv-john-doe", "osv-johnny-does"
        assert {a, b} <= before
        head = resolver.decide(a, b, Judgement.POSITIVE).id
        store.update(head)
        assert {e.id for e in view.entities()} == (before - {a, b}) | {head}
        merged = view.get_entity(head)
        assert isinstance(merged, Entity)
        resolver.explode(head)
        assert {e.id for e in view.entities()} == before
    finally:
        store.close()
