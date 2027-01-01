import logging
from collections.abc import Generator, Iterator, Sequence
from contextlib import closing

from followthemoney import model, registry
from followthemoney.helpers import check_person_cutoff
from nomenklatura import Judgement
from nomenklatura.blocker.index import BlockingMatches, Index, batched
from nomenklatura.cache import Cache
from nomenklatura.enrich.common import BaseEnricher, EnricherConfig, EnrichmentException
from nomenklatura.matching import EntityResolveRegression, get_algorithm
from nomenklatura.resolver import Identifier, LiveLinker

from zavod.archive import dataset_state_path
from zavod.context import Context
from zavod.entity import Entity
from zavod.integration.dedupe import get_dataset_linker
from zavod.meta import Dataset, get_catalog, get_multi_dataset
from zavod.reset import reset_caches
from zavod.runner.util import (
    check_publishability,
    emit_external_reference_stub,
    is_analyzer_stub,
    prune_unpublishable_references,
    should_promote,
)
from zavod.runtime.manifest import Manifest
from zavod.store import View, get_store

log = logging.getLogger(__name__)

# A search against a large register has to read further down the lists of
# entities sharing a term than the blocker's default, which is set for xref:
# there, most subjects would be left with few candidates or none.
BLOCKER_OPTIONS = {"posting_budget": 1500, "max_candidates": 50}


class LocalEnricher(BaseEnricher[Dataset]):
    """
    Uses a local index to look up entities in a given dataset.

    Discovery scores a bounded shortlist with the configured matcher.
    Shared IDs and confirmed aliases are retrieved separately, even when
    no terms match. The cutoff and limit apply only to discovery.

    Args:
        `config`: a dictionary of configuration options.
          `dataset`: `str` - the name of the dataset to enrich against.
          `cutoff`: `float` - (default 0.5) the minimum score required to be a match.
          `limit`: `int` - (default 10) the maximum number of top scoring matches
            to return.
          `algorithm`: `str` (default er-unstable) - the name of the algorithm
              to use for matching.
          `blocker`: `dict` - options of the blocking index, such as
            `posting_budget` and `max_candidates`, in place of the defaults
            in `BLOCKER_OPTIONS`.

    """

    def __init__(self, dataset: Dataset, cache: Cache, config: EnricherConfig):
        super().__init__(dataset, cache, config)
        assert dataset.model.full_dataset is not None, (
            "LocalEnricher requires a target dataset name as `full_dataset`"
        )
        algo_name = config.get("algorithm", EntityResolveRegression.NAME)
        _algorithm = get_algorithm(algo_name)
        if _algorithm is None:
            raise Exception(f"Unknown algorithm: {algo_name}")
        self._algorithm = _algorithm
        self._algorithm_config = _algorithm.default_config()
        self._cutoff = float(config.get("cutoff", 0.5))
        self._limit = int(config.get("limit", 10))

        target_dataset = get_catalog().require(dataset.model.full_dataset)
        target_linker = get_dataset_linker(target_dataset)
        self.target_store = get_store(
            Manifest.get_transient(target_dataset), target_linker, external=False
        )
        try:
            self.target_view = self.target_store.view(target_dataset)
            index_path = dataset_state_path(target_dataset.name) / "enrich-index"
            options = {**BLOCKER_OPTIONS, **config.get("blocker", {})}
            self._index = Index(self.target_view, index_path, options=options)
            self._index.build()
        except BaseException:
            self.target_store.close()
            raise

    def close(self) -> None:
        try:
            self._index.close()
        finally:
            self.target_store.close()

    def candidates(
        self, subjects: Iterator[Entity]
    ) -> Generator[tuple[Identifier, BlockingMatches], None, None]:
        entity_generator = (
            e for e in subjects if self._filter_entity(e) and not is_analyzer_stub(e)
        )
        yield from self._index.match_entities(entity_generator)

    def direct_matches(
        self, ids: list[str], linker: LiveLinker[Entity] | None
    ) -> dict[str, list[Entity]]:
        """Look up shared IDs and confirmed aliases even for empty shortlists."""
        canonical = self.target_store.linker.get_canonical
        keys: dict[str, dict[str, None]] = {}
        for key in ids:
            direct = [key]
            if linker is not None:
                direct.extend(sorted(linker.get_referents(key)))
            keys[key] = dict.fromkeys(map(canonical, direct))

        # Subjects often share the same target. Fetch each target once per batch.
        unique = dict.fromkeys(key for group in keys.values() for key in group)
        hits: dict[str, Entity] = {}
        for batch in batched(unique, 128):
            for hit in self.target_view.get_entities_aligned(list(batch)):
                if hit is not None and hit.id is not None:
                    hits[hit.id] = hit
        return {
            key: [hits[k] for k in group if k in hits] for key, group in keys.items()
        }

    def match_candidates(
        self,
        entity: Entity,
        candidates: BlockingMatches,
        linker: LiveLinker[Entity] | None = None,
        *,
        direct: list[Entity] | None = None,
        targets: dict[str, Entity | None] | None = None,
    ) -> Generator[Entity, None, None]:
        """Keep confirmed targets outside the discovery limit and score cutoff."""
        assert entity.id is not None
        if direct is None:
            direct = self.direct_matches([entity.id], linker)[entity.id]
        for hit in direct:
            if hit.id is None or not entity.schema.can_match(hit.schema):
                continue
            if (
                linker is None
                or linker.get_judgement(entity.id, hit.id) == Judgement.POSITIVE
            ):
                yield hit
        known = {hit.id for hit in direct}
        canonical = self.target_store.linker.get_canonical
        keys = dict.fromkeys(canonical(key.id) for key, _ in candidates)
        for key in known:
            if key is not None:
                keys.pop(key, None)

        scores: list[tuple[float, Entity]] = []
        if targets is None:
            targets = {}
        for batch in batched(keys, 128):
            missing = [key for key in batch if key not in targets]
            if missing:
                found = self.target_view.get_entities_aligned(missing)
                targets.update(zip(missing, found, strict=True))
            for key in batch:
                match = targets[key]
                if (
                    match is None
                    or match.id is None
                    or not entity.schema.can_match(match.schema)
                ):
                    continue
                if linker is not None:
                    decision = linker.get_judgement(entity.id, match.id)
                    if decision in (Judgement.NEGATIVE, Judgement.UNSURE):
                        continue
                    if decision == Judgement.POSITIVE:
                        yield match
                        continue

                result = self._algorithm.compare(entity, match, self._algorithm_config)
                if result.score < self._cutoff:
                    continue

                scores.append((result.score, match))

        scores.sort(key=lambda s: s[0], reverse=True)
        for algo_score, proxy in scores[: self._limit]:
            yield proxy

    def _traverse_nested(
        self, entity: Entity, path: Sequence[str] = ()
    ) -> Generator[Entity, None, None]:
        """Expand starting from a match, recursing to related non-edge entities"""
        assert entity.id is not None

        yield entity

        if len(path) > 1:
            return
        if not entity.schema.edge and len(path) > 0:
            return

        next_path = list(path)
        next_path.append(entity.id)
        for prop, adjacent in self.target_view.get_adjacent(entity):
            if prop.type != registry.entity:
                continue
            if adjacent.id in path:
                continue

            yield from self._traverse_nested(adjacent, next_path)

    def expand(self, match: Entity) -> Generator[Entity, None, None]:
        yield from self._traverse_nested(match)

    def expand_wrapped(
        self, entity: Entity, match: Entity
    ) -> Generator[Entity, None, None]:
        """Yield the confirmed match itself, followed by entities related to
        it in the external source (e.g. officers, owners, family members).

        Only yields if ``entity`` passes the filter."""
        if not self._filter_entity(entity):
            return
        yield from self.expand(match)


def save_match(
    context: Context,
    enricher: LocalEnricher,
    entity: Entity,
    match: Entity,
    subject_view: View,
    topic_gated: bool,
    enrich_topics: frozenset[str],
) -> None:
    assert match.id is not None
    assert entity.id is not None
    if not entity.schema.can_match(match.schema):
        return None
    judgement = context.resolver.get_judgement(match.id, entity.id)

    if judgement == Judgement.NO_JUDGEMENT:
        context.emit(match, external=True)

    # Store previously confirmed matches to the database and make
    # them visible:
    if judgement == Judgement.POSITIVE:
        context.log.info(f"Enrich [{entity}]: {match!r}")
        expanded = list(enricher.expand_wrapped(entity, match))
        expanded = [adj for adj in expanded if not check_person_cutoff(adj)]

        if topic_gated:
            # The first expansion result is the confirmed match itself. Keep it
            # visible; gate the graph context that follows it on risk topics assigned
            # by the subject datasets and analyzers or being supporting schemata.
            publishable = check_publishability(expanded, subject_view, enrich_topics)
            for adj in expanded:
                external = not should_promote(adj, publishable)
                if not external:
                    # A batch may share this target across subjects. Pruning
                    # is specific to the current expansion.
                    adj = adj.clone_without_statements({})
                    pruned = prune_unpublishable_references(context, adj, publishable)
                    emit_external_reference_stub(context, adj, pruned)
                context.emit(adj, external=external)
        else:
            for adj in expanded:
                context.emit(adj, external=False)


def enrich(context: Context) -> None:
    scope = get_multi_dataset(get_catalog(), context.dataset.inputs)
    # The Context resolver is read-only here (save_match only reads judgements),
    # so its load commits as a no-op along with the cache via context.close().
    context.log.info(f"Enriching {scope.name} ({[d.name for d in scope.datasets]})")

    config = dict(context.dataset.config)
    topic_gated: bool = bool(config.get("topic_gated", False))
    with closing(LocalEnricher(context.dataset, context.cache, config)) as enricher:
        _enrich(context, scope, enricher, topic_gated)


def _enrich(
    context: Context, scope: Dataset, enricher: LocalEnricher, topic_gated: bool
) -> None:
    """Match subjects while the target index is open."""
    # The same resolved set gates expansion context (check_publishability) and
    # filters which subject entities are matched and expanded at all
    # (BaseEnricher._filter_entity). That coupling guarantees the confirmed match
    # always passes the gate, so supporting entities never publish disconnected.
    enrich_topics: frozenset[str] = frozenset(enricher.filter_topics)
    if topic_gated and not enrich_topics:
        raise ValueError(
            "topic_gated=True requires `topics` to be configured: without a "
            "subject topic filter, expansion of untagged matches would emit "
            "disconnected supporting entities."
        )

    linker = context.resolver.linker
    # Commit the resolver's load-time read (and the cache-table DDL) so no
    # transaction is held open across the store build and index build below; the
    # resolver is in-memory after the load.
    context.flush()
    subject_store = get_store(
        Manifest.get_transient(scope), linker, external=topic_gated
    )
    # When topic-gated, read the subject store including external statements so
    # the analyzer's topic patches on ingested-but-untagged neighbours are
    # visible.
    try:
        subject_view = subject_store.view(scope, external=topic_gated)
        reset_caches()
        context.log.info("Matching candidates...")
        schemata = list(model.matchable_schemata())
        if len(enricher._filter_schemata):
            schemata = [s for s in schemata if s.name in enricher._filter_schemata]
        entities = subject_view.entities(include_schemata=schemata)
        candidates = enricher.candidates(entities)
        entity_idx = 0
        for batch in batched(candidates, 128):
            # The target snapshot is immutable. Reuse shared candidates only
            # within this batch, retaining at most one shortlist of discovery
            # records for each of its 128 subjects.
            targets: dict[str, Entity | None] = {}
            direct = enricher.direct_matches([key.id for key, _ in batch], linker)
            # Subjects with neither direct hits nor tokens need no second assembly.
            active = [
                (key, matches) for key, matches in batch if matches or direct[key.id]
            ]
            subjects = subject_view.get_entities_aligned([key.id for key, _ in active])
            for (entity_id, candidate_set), subject_entity in zip(
                active, subjects, strict=True
            ):
                entity_idx += 1
                if entity_idx > 0 and entity_idx % 100 == 0:
                    context.flush()
                if entity_idx > 0 and entity_idx % 10000 == 0:
                    context.log.info(f"Enriched {entity_idx} entities...")
                if subject_entity is None:
                    context.log.error(f"Missing entity: {entity_id!r}")
                    continue
                try:
                    for match in enricher.match_candidates(
                        subject_entity,
                        candidate_set,
                        linker,
                        direct=direct[entity_id.id],
                        targets=targets,
                    ):
                        save_match(
                            context,
                            enricher,
                            subject_entity,
                            match,
                            subject_view,
                            topic_gated,
                            enrich_topics,
                        )
                except EnrichmentException as exc:
                    context.log.error(f"Enrichment error {subject_entity!r}: {exc!s}")
        context.log.info("Enrichment process complete.")
    finally:
        subject_store.close()
