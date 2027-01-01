import pytest
from nomenklatura import Resolver
from nomenklatura.db import Session
from nomenklatura.judgement import Judgement

from zavod import settings
from zavod.archive import dataset_state_path
from zavod.crawl import crawl_dataset
from zavod.entity import Entity
from zavod.integration.dedupe import blocking_xref, explode_cluster, merge_entities
from zavod.meta import Dataset
from zavod.store import get_store
from zavod.tests.util import get_manifest


def test_store_access(
    testdataset1: Dataset, resolver: Resolver[Entity], session: Session
):
    crawl_dataset(testdataset1, settings.RUN_VERSION)
    assert list(resolver.get_candidates()) == []
    assert list(resolver.get_judgements()) == []

    store = get_store(get_manifest(testdataset1), resolver.linker)
    state_path = dataset_state_path(testdataset1.name)
    blocking_xref(resolver, session, store, state_path)
    candidates = list(resolver.get_candidates())
    assert candidates
    for target, source, score in candidates:
        assert score is not None
        assert score >= 0.0
        edge = resolver.get_edge(target, source)
        assert edge is not None
        assert edge.judgement == Judgement.NO_JUDGEMENT
        assert edge.user == "zavod/xref"


def test_excluded_schemata_yield_no_candidates(
    testdataset1: Dataset, resolver: Resolver[Entity], session: Session
):
    crawl_dataset(testdataset1, settings.RUN_VERSION)
    store = get_store(get_manifest(testdataset1), resolver.linker)
    state_path = dataset_state_path(testdataset1.name)
    blocking_xref(
        resolver, session, store, state_path, exclude_schemata=["LegalEntity"]
    )
    assert list(resolver.get_candidates()) == []


def test_resolve_dedupe(testdataset1: Dataset, resolver: Resolver[Entity]):
    stats = crawl_dataset(testdataset1, settings.RUN_VERSION)
    assert list(resolver.get_candidates()) == []
    assert list(resolver.get_judgements()) == []
    canonical = resolver.decide(
        "osv-john-doe", "osv-johnny-does", Judgement.POSITIVE, user="test"
    )
    store = get_store(get_manifest(testdataset1), resolver.linker)
    view = store.default_view()
    for ent in view.entities():
        assert ent.id != "osv-john-doe"
        assert ent.id != "osv-johnny-does"
    ent_count = len(list(view.entities()))
    store.close()
    assert ent_count == stats.entities - 1
    assert resolver.get_referents(canonical.id) == {
        "osv-john-doe",
        "osv-johnny-does",
    }


def test_resolver_tools(resolver: Resolver[Entity]):
    assert resolver.get_canonical("foo") == "foo"
    assert resolver.get_canonical("bar") == "bar"
    new_id = merge_entities(resolver, ["foo", "bar"])
    assert new_id != "foo"
    assert resolver.get_canonical("foo") == new_id

    resolver.decide("foo", "qux", Judgement.NEGATIVE)
    assert resolver.get_canonical("qux") != new_id
    qx_id = merge_entities(resolver, ["qux", "quux"])

    assert resolver.get_canonical("qux") == qx_id
    explode_cluster(resolver, qx_id)
    assert resolver.get_canonical("qux") == "qux"
    assert resolver.get_judgement("foo", "qux") == Judgement.NO_JUDGEMENT

    resolver.decide("foo", "qux", Judgement.NEGATIVE)
    with pytest.raises(ValueError):
        merge_entities(resolver, ["foo", "qux"])
    clus_id = merge_entities(resolver, ["foo", "qux"], force=True)
    assert clus_id == new_id

    resolver.decide("foo", "quux", Judgement.UNSURE)
    clus_id = merge_entities(resolver, ["foo", "quux"])
    assert clus_id == new_id
