from contextlib import closing
from copy import deepcopy

import pytest
from followthemoney.dataset import Version
from nomenklatura.blocker.index import BlockingMatches
from nomenklatura.db import make_session
from nomenklatura.judgement import Judgement
from nomenklatura.resolver import Identifier
from structlog.testing import capture_logs

from zavod import settings
from zavod.archive import clear_data_path
from zavod.context import Context
from zavod.crawl import crawl_dataset
from zavod.entity import Entity
from zavod.exc import RunFailedException
from zavod.integration.dedupe import get_resolver
from zavod.meta import Dataset
from zavod.runner.local_enricher import LocalEnricher
from zavod.store import get_store
from zavod.tests.util import finish_statements, get_manifest, make_context

DATASET_DATA = {
    "name": "test_enricher",
    "title": "An enrichment dataset",
    "config": {"cutoff": 0.5, "algorithm": "logic-v1"},
    "entry_point": "zavod.runner.local_enricher:enrich",
    "inputs": ["testdataset_enrich_subject"],
}
UMBRELLA_CORP = {
    "schema": "LegalEntity",
    "id": "xxx",
    "properties": {"name": ["Umbrella Corp."], "topics": ["reg.warn"]},
}
JON_DOVER = {
    "schema": "Person",
    "id": "abc-jona-dova",  # Initially different from dataset
    "properties": {"name": ["Jonathan Dover"]},  # Different from dataset
}
AAA_USD_ISK = {
    "schema": "Security",
    "id": "us-aaa-usd-isk",
    "properties": {"name": ["AAA USD ISK"]},
}
AAA_BANK = {
    "schema": "Organization",
    "id": "us-aaa-inc",
    "properties": {"name": ["AAA Inc."]},
}


def make_enricher_dataset(dataset_data, target_dataset):
    dataset_data_copy = deepcopy(dataset_data)
    dataset_data_copy["full_dataset"] = target_dataset
    return Dataset.make(dataset_data_copy)


def load_enricher(context: Context, dataset_data, target_dataset: str):
    dataset = make_enricher_dataset(dataset_data, target_dataset)
    return LocalEnricher(dataset, context.cache, dataset.config)


def test_enrich_process(testdataset1: Dataset, testdataset_enrich_subject: Dataset):
    """We match and expand an entity with a similar name"""

    # Make a little subject dataset
    crawl_dataset(testdataset_enrich_subject, settings.RUN_VERSION)

    # Treat testdataset1 as the target dataset
    crawl_dataset(testdataset1, settings.RUN_VERSION)

    # Enrich the subject against the target
    with make_session() as session:
        resolver = get_resolver(session)
        resolver.load_into_memory()
        assert list(resolver.get_candidates()) == []
        assert list(resolver.get_judgements()) == []
    enricher_ds = make_enricher_dataset(DATASET_DATA, testdataset1.name)
    crawl_dataset(enricher_ds, settings.RUN_VERSION)
    assert enricher_ds.name == "test_enricher"

    with make_session() as session:
        resolver = get_resolver(session)
        resolver.load_into_memory()
        store = get_store(get_manifest(enricher_ds), resolver.linker)
        internals = list(store.view(enricher_ds, external=False).entities())
        assert len(internals) == 0, internals
        externals = list(store.view(enricher_ds, external=True).entities())
        assert len(externals) == 1, externals
        store.close()

        # Judge a match candidate (committed on block exit, before the next crawl)
        canon_id = resolver.decide("osv-umbrella-corp", "xxx", Judgement.POSITIVE)

    # Enrich again, now with internals
    clear_data_path(enricher_ds.name)
    crawl_dataset(enricher_ds, settings.RUN_VERSION)

    with make_session() as session:
        resolver = get_resolver(session)
        resolver.load_into_memory()
        store = get_store(get_manifest(enricher_ds), resolver.linker)
        internals = list(store.view(enricher_ds, external=False).entities())
        assert len(internals) == 3, internals
        externals = list(store.view(enricher_ds, external=True).entities())
        for external in externals:
            for statement in external.statements:
                assert not statement.external, statement

        view = store.view(enricher_ds)
        match = view.get_entity(canon_id.id)
        # The view covers only the enricher dataset, so the subject's own name,
        # "Umbrella Corp.", is not part of the entity.
        assert match.get("name") == ["Umbrella Corporation"]
        assert match.schema.name == "Company"
        _, ownership = list(view.get_inverted(canon_id.id))[0]
        owner = view.get_entity(ownership.get("owner")[0])
        assert owner.id == "osv-oswell-spencer"
        store.close()


def test_enrich_id_match(vcontext: Context):
    """We match an entity with same ID"""
    crawl_dataset(vcontext.dataset, Version.new())
    enricher = load_enricher(vcontext, DATASET_DATA, "testdataset1")
    entity = Entity.from_data(vcontext.dataset, JON_DOVER)
    candidates = {id_.id: cands for id_, cands in enricher.candidates([entity])}

    # Not a match with a different ID
    assert entity.id != "osv-john-doe"
    assert candidates == {entity.id: []}
    assert len(list(enricher.match_candidates(entity, []))) == 0

    # But when the id matches, it's a match
    entity.id = "osv-john-doe"
    results = list(enricher.match_candidates(entity, []))
    assert len(results) == 1, results
    assert str(results[0].id) == entity.id, results[0]


def test_expand_securities(vcontext: Context, testdataset_securities: Dataset):
    """test that we don't expand to sibling securities via the issuer"""
    crawl_dataset(testdataset_securities, settings.RUN_VERSION)
    enricher = load_enricher(vcontext, DATASET_DATA, testdataset_securities.name)
    entity = Entity.from_data(vcontext.dataset, AAA_USD_ISK)
    candidates = {id_.id: cands for id_, cands in enricher.candidates([entity])}

    # Match
    results = list(enricher.match_candidates(entity, candidates[entity.id]))
    assert len(results) == 2, results  # USD EUR is also a match
    assert str(results[0].id) == "osv-isin-a", results[0]

    # Expand
    internals = list(enricher.expand(results[0]))
    assert len(internals) == 2, internals

    assert internals[0].schema.name == "Security"
    assert internals[0].id == "osv-isin-a"
    assert internals[1].schema.name == "Organization"
    assert internals[1].id == "osv-lei-a"


def test_expand_issuers(vcontext: Context, testdataset_securities: Dataset):
    """test that we expand to the securities of an issuer"""
    crawl_dataset(testdataset_securities, settings.RUN_VERSION)
    enricher = load_enricher(vcontext, DATASET_DATA, "testdataset_securities")
    entity = Entity.from_data(vcontext.dataset, AAA_BANK)
    candidates = {id_.id: cands for id_, cands in enricher.candidates([entity])}

    # Match
    results = list(enricher.match_candidates(entity, candidates[entity.id]))
    assert len(results) == 1, results
    assert str(results[0].id) == "osv-lei-a", results[0]

    # Expand
    internals = list(enricher.expand(results[0]))
    assert len(internals) == 3, internals

    assert internals[0].schema.name == "Organization"
    assert internals[0].id == "osv-lei-a"
    assert internals[1].schema.name == "Security"
    assert internals[2].schema.name == "Security"
    assert internals[1].id != internals[2].id
    assert internals[1].id[:-1] == internals[2].id[:-1] == "osv-isin-"


def test_full_candidate_list_scored(vcontext: Context):
    """The blocker hands over a ranked, pre-trimmed candidate list; every entry
    in it gets matcher-scored. A true match at the tail of the list, behind a
    long run of widely-spread higher index scores, must still be found (the
    former max_bin walk would have halted before reaching it)."""
    crawl_dataset(vcontext.dataset, Version.new())
    enricher = load_enricher(vcontext, DATASET_DATA, "testdataset1")
    entity = Entity.from_data(vcontext.dataset, UMBRELLA_CORP)

    candidates: BlockingMatches = [
        (Identifier.get(f"osv-no-such-entity-{i}"), 130.0 - i * 10.0) for i in range(12)
    ]
    candidates.append((Identifier.get("osv-umbrella-corp"), 3.0))

    results = list(enricher.match_candidates(entity, candidates))
    assert len(results) == 1, results
    assert str(results[0].id) == "osv-umbrella-corp", results[0]


def test_cutoff(vcontext: Context):
    """We don't match an entity if its score is lower than the cutoff."""
    crawl_dataset(vcontext.dataset, Version.new())
    dataset_data = deepcopy(DATASET_DATA)
    dataset_data["config"]["cutoff"] = 0.99
    enricher = load_enricher(vcontext, dataset_data, "testdataset1")
    entity = Entity.from_data(vcontext.dataset, UMBRELLA_CORP)
    candidates = {id_.id: cands for id_, cands in enricher.candidates([entity])}
    results = list(enricher.match_candidates(entity, candidates[entity.id]))
    assert len(results) == 0, results


def test_limit(vcontext: Context):
    """We only return limit matches per entity"""
    crawl_dataset(vcontext.dataset, Version.new())
    dataset_data = deepcopy(DATASET_DATA)
    dataset_data["config"]["limit"] = 0
    enricher = load_enricher(vcontext, dataset_data, "testdataset1")
    entity = Entity.from_data(vcontext.dataset, UMBRELLA_CORP)
    candidates = {id_.id: cands for id_, cands in enricher.candidates([entity])}
    results = list(enricher.match_candidates(entity, candidates[entity.id]))
    assert len(results) == 0, results


@pytest.mark.parametrize(
    ("blocker", "budget", "candidates"),
    [
        (None, 1500, 50),
        ({}, 1500, 50),
        ({"posting_budget": 300}, 300, 50),
        ({"max_candidates": 20}, 1500, 20),
        ({"posting_budget": 300, "max_candidates": 20}, 300, 20),
    ],
)
def test_blocker_options_default_to_a_deep_search_unless_the_dataset_sets_them(
    vcontext: Context, blocker, budget, candidates
):
    crawl_dataset(vcontext.dataset, Version.new())
    dataset_data = deepcopy(DATASET_DATA)
    if blocker is not None:
        dataset_data["config"]["blocker"] = blocker
    with closing(load_enricher(vcontext, dataset_data, "testdataset1")) as enricher:
        assert enricher._index.posting_budget == budget
        assert enricher._index.max_candidates == candidates


def test_topic_gated_requires_topics(testdataset1: Dataset):
    """topic_gated without `topics` is a config error: subjects wouldn't be
    topic-filtered, so untagged matches could emit disconnected supporting
    entities."""
    crawl_dataset(testdataset1, settings.RUN_VERSION)
    dataset_data = deepcopy(DATASET_DATA)
    dataset_data["config"]["topic_gated"] = True
    enricher_ds = make_enricher_dataset(dataset_data, testdataset1.name)
    with pytest.raises(RunFailedException):
        crawl_dataset(enricher_ds, settings.RUN_VERSION)


def test_topic_gated_prunes_unpublishable_references(
    testdataset_securities: Dataset, testdataset_enrich_subject: Dataset
):
    """A promoted entity referencing an entity that isn't published internally
    (e.g. a security whose issuer has no risk topic) is emitted without that
    reference, so the published dataset has no dangling references."""
    clear_data_path(testdataset_enrich_subject.name)
    crawl_dataset(
        testdataset_securities, settings.RUN_VERSION
    )  # enriching against this

    # With no name or identifier to block on, only the decision can find it.
    subject_security = {
        "schema": "Security",
        "id": "sub-isin-a",
        "properties": {"topics": ["reg.warn"]},
    }
    subject_ctx = make_context(testdataset_enrich_subject)
    subject_ctx.emit(Entity.from_data(testdataset_enrich_subject, subject_security))
    finish_statements(subject_ctx)
    subject_ctx.close()

    # Confirm the match (committed on block exit, before the enrich crawl)
    with make_session() as session:
        resolver = get_resolver(session)
        resolver.load_into_memory()
        canon_id = resolver.decide("osv-isin-a", "sub-isin-a", Judgement.POSITIVE)

    dataset_data = deepcopy(DATASET_DATA)
    dataset_data["config"]["topic_gated"] = True
    dataset_data["config"]["topics"] = ["reg.warn"]
    enricher_ds = make_enricher_dataset(dataset_data, testdataset_securities.name)
    clear_data_path(enricher_ds.name)
    with capture_logs() as cap_logs:
        crawl_dataset(enricher_ds, settings.RUN_VERSION)
    assert {
        "event": "Demoting reference to unpublishable entity to external",
        "log_level": "info",
        "entity_id": "osv-isin-a",
        "prop": "issuer",
        "ref": "osv-lei-a",
    } in cap_logs

    with make_session() as session:
        resolver = get_resolver(session)
        resolver.load_into_memory()
        store = get_store(get_manifest(enricher_ds), resolver.linker)
        view_internal = store.view(enricher_ds, external=False)
        view_all = store.view(enricher_ds, external=True)

        # The matched security is published, without the dangling issuer ref.
        security = view_internal.get_entity(canon_id.id)
        assert security is not None
        assert security.get("issuer") == [], security.get("issuer")

        # The issuer has no gating topic in the subject store → external only.
        assert view_internal.get_entity("osv-lei-a") is None
        assert view_all.get_entity("osv-lei-a") is not None

        # The pruned reference is kept in an external stub so the graph
        # analyzer can still discover the relationship and tag the issuer.
        security_all = view_all.get_entity(canon_id.id)
        assert security_all is not None
        assert "osv-lei-a" in security_all.get("issuer")
        store.close()


def test_enrich_topic_gated(testdataset1: Dataset, testdataset_enrich_subject: Dataset):
    """With topic_gated=True, the matched entity (which has a topic) is emitted
    internal; an adjacent untagged risk-target entity is emitted external. Once
    that neighbour is tagged in the subject store, a subsequent run promotes
    both the node and the connecting edge to internal."""
    clear_data_path(testdataset_enrich_subject.name)
    crawl_dataset(testdataset_enrich_subject, settings.RUN_VERSION)  # enriching this
    crawl_dataset(testdataset1, settings.RUN_VERSION)  # enriching against this

    # Confirm the match (committed on block exit, before the enrich crawl)
    with make_session() as session:
        resolver = get_resolver(session)
        resolver.load_into_memory()
        canon_id = resolver.decide("osv-umbrella-corp", "xxx", Judgement.POSITIVE)

    dataset_data = deepcopy(DATASET_DATA)
    dataset_data["config"]["topic_gated"] = True
    dataset_data["config"]["topics"] = ["reg.warn", "crime.boss"]
    enricher_ds = make_enricher_dataset(dataset_data, testdataset1.name)
    clear_data_path(enricher_ds.name)
    crawl_dataset(enricher_ds, settings.RUN_VERSION)

    with make_session() as session:
        resolver = get_resolver(session)
        resolver.load_into_memory()
        store = get_store(get_manifest(enricher_ds), resolver.linker)
        view_internal = store.view(enricher_ds, external=False)
        view_all = store.view(enricher_ds, external=True)

        # The matched entity has topic "reg.warn" in the subject store → emitted internal.
        internals = list(view_internal.entities())
        assert len(internals) == 1, internals
        assert internals[0].id == canon_id

        # oswell-spencer is reachable from the match but absent from the subject store
        # (only the enrich subject is in scope), so it must be external only.
        assert view_all.get_entity("osv-oswell-spencer") is not None
        # oswell-spencer has no topic in the subject store → must be external
        assert view_internal.get_entity("osv-oswell-spencer") is None, ""

        # Ownership edge: oswell-spencer endpoint has no topic → external.
        inverted = list(view_all.get_inverted(canon_id.id))
        ownership_entities = [e for _, e in inverted if e.schema.edge]
        assert len(ownership_entities) == 1, ownership_entities
        ownership_id = ownership_entities[0].id
        # ownership edge has an untagged endpoint → must be external
        assert view_internal.get_entity(ownership_id) is None
        store.close()

    # --- Round 2: give oswell-spencer a risk topic in the subject store ---
    # Simulate what the graph analyzer would do after the first enricher run:
    # tag an adjacent (currently external) entity with a topic and emit external.
    subject_ctx = make_context(testdataset_enrich_subject)
    subject_ctx.emit(Entity.from_data(testdataset_enrich_subject, UMBRELLA_CORP))
    oswell_patch = Entity.from_data(
        testdataset_enrich_subject,
        {
            "schema": "Person",
            "id": "osv-oswell-spencer",
            "properties": {"topics": ["crime.boss"]},
        },
    )
    subject_ctx.emit(oswell_patch, external=True)
    finish_statements(subject_ctx)
    subject_ctx.close()

    clear_data_path(enricher_ds.name)
    crawl_dataset(enricher_ds, settings.RUN_VERSION)

    with make_session() as session:
        resolver = get_resolver(session)
        resolver.load_into_memory()
        store = get_store(get_manifest(enricher_ds), resolver.linker)
        view_internal = store.view(enricher_ds, external=False)
        view_all = store.view(enricher_ds, external=True)

        # Both endpoints of the ownership now carry risk topics → all three emitted internal.
        internals = list(view_internal.entities())
        # umbrella-corp, oswell-spencer, ownership edge
        assert len(internals) == 3, internals

        assert view_internal.get_entity(canon_id.id) is not None
        # oswell-spencer now has a risk topic in the subject store → must be internal
        assert view_internal.get_entity("osv-oswell-spencer") is not None

        inverted = list(view_all.get_inverted(canon_id.id))
        ownership_entities = [e for _, e in inverted if e.schema.edge]
        assert len(ownership_entities) == 1, ownership_entities
        ownership_id = ownership_entities[0].id
        # ownership edge: both endpoints now have topics → must be internal
        assert view_internal.get_entity(ownership_id) is not None
        store.close()


def test_confirmed_without_tokens(vcontext: Context):
    crawl_dataset(vcontext.dataset, Version.new())
    data = deepcopy(DATASET_DATA)
    data["config"]["limit"] = 0
    enricher = load_enricher(vcontext, data, "testdataset1")
    try:
        entity = Entity.from_data(vcontext.dataset, JON_DOVER)
        vcontext.resolver.decide(entity.id, "osv-john-doe", Judgement.POSITIVE)
        matches = [(Identifier.get("osv-john-doe"), 0.1)]
        for shortlist in ([], matches):
            results = list(
                enricher.match_candidates(entity, shortlist, vcontext.resolver.linker)
            )
            assert [e.id for e in results] == ["osv-john-doe"]
    finally:
        enricher.close()


def test_empty_shortlist_reaches_direct_lookup(vcontext: Context):
    """The runner must still see eligible subjects with no discovery tokens."""
    crawl_dataset(vcontext.dataset, Version.new())
    enricher = load_enricher(vcontext, DATASET_DATA, "testdataset1")
    try:
        entity = Entity.from_data(
            vcontext.dataset,
            {
                "schema": "Person",
                "id": "test-subject",
                "properties": {"topics": ["sanction"]},
            },
        )
        vcontext.resolver.decide(entity.id, "osv-john-doe", Judgement.POSITIVE)
        groups = list(enricher.candidates(iter([entity])))
        assert groups == [(Identifier.get(entity.id), [])]
        matches = list(
            enricher.match_candidates(entity, groups[0][1], vcontext.resolver.linker)
        )
        assert [match.id for match in matches] == ["osv-john-doe"]
    finally:
        enricher.close()


def test_targets_reused_without_sharing_decisions(vcontext: Context):
    crawl_dataset(vcontext.dataset, Version.new())
    enricher = load_enricher(vcontext, DATASET_DATA, "testdataset1")
    try:
        target_id = "osv-umbrella-corp"
        candidates = [(Identifier.get(target_id), 1.0)]
        targets: dict[str, Entity | None] = {}
        first = Entity.from_data(vcontext.dataset, UMBRELLA_CORP)
        second = Entity.from_data(vcontext.dataset, dict(UMBRELLA_CORP, id="second"))
        vcontext.resolver.decide(second.id, target_id, Judgement.NEGATIVE)
        hits = list(
            enricher.match_candidates(
                first, candidates, vcontext.resolver.linker, targets=targets
            )
        )
        assert hits == [targets[target_id]]
        assert not list(
            enricher.match_candidates(
                second, candidates, vcontext.resolver.linker, targets=targets
            )
        )
        assert targets[target_id] is hits[0]
    finally:
        enricher.close()
