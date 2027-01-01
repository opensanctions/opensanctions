from collections.abc import Generator

from followthemoney import Schema
from followthemoney.property import Property
from nomenklatura.store import View

from zavod.entity import Entity
from zavod.exporters.consolidate import consolidate_entity
from zavod.meta import Dataset
from zavod.store import View as ZavodView


class ViewFragment(View[Dataset, Entity]):
    """This is a cached fragment of a View that allows for efficient retrieval of a small subset of entities
    from a larger View. It is useful for accelerating multiple exporters that access the same entity context.

    Every entity a fragment returns is consolidated, including the entity it
    was made for: it is given the raw entities of the store view, which the
    view shares with the export traversal, and hands out consolidated copies.
    """

    MAX_BUFFER = 1_000

    def __init__(self, view: ZavodView, entity: Entity):
        self.view: ZavodView = view
        self.entity = consolidate_entity(view.store.linker, entity)
        self._entities: dict[str, Entity | None] = {}
        self._inverted: dict[str, list[tuple[Property, str]]] = {}
        if self.entity.id is not None:
            self._entities[self.entity.id] = self.entity

    def has_entity(self, id: str) -> bool:
        return self.get_entity(id) is not None

    def get_entity(self, id: str) -> Entity | None:
        if id in self._entities:
            return self._entities[id]
        raw = self.view.get_entity(id)
        if raw is None:
            return None
        consolidated = consolidate_entity(self.view.store.linker, raw)
        if len(self._entities) < self.MAX_BUFFER:
            self._entities[id] = consolidated
        return consolidated

    def get_inverted(self, id: str) -> Generator[tuple[Property, Entity], None, None]:
        if id in self._inverted:
            for prop, owner in self._inverted[id]:
                cached = self.get_entity(owner)
                if cached is not None:
                    yield prop, cached
            return

        # A single owner can point at the root through several roles. Cache
        # each role once, and only publish a complete, bounded traversal.
        links: list[tuple[Property, str]] = []
        for prop, raw in self.view.get_inverted(id):
            if raw.id is None:
                continue
            if len(links) <= self.MAX_BUFFER:
                links.append((prop, raw.id))
            consolidated = self._entities.get(raw.id)
            if consolidated is None:
                consolidated = consolidate_entity(self.view.store.linker, raw)
                if len(self._entities) < self.MAX_BUFFER:
                    self._entities[raw.id] = consolidated
            yield prop, consolidated
        if len(links) <= self.MAX_BUFFER:
            self._inverted[id] = links

    def entities(
        self,
        include_schemata: list[Schema] | None = None,
        prefetch_nested: bool = False,
    ) -> Generator[Entity, None, None]:
        # Don't cache entities here
        raise NotImplementedError("This method should not be called on a ViewFragment!")
