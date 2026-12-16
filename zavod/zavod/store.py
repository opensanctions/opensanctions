from pathlib import Path
from tempfile import TemporaryDirectory

from followthemoney.exc import InvalidData
from followthemoney import Statement
from nomenklatura import duck
from nomenklatura.resolver import Linker, NativeLinker
from nomenklatura.store import Store
from nomenklatura.store.redb import RedbStore, build_from_relation
from nomenklatura.store.base import View as BaseView
from nomenklatura.store.duckdb_batch import DuckDBBatchStore

from zavod import settings
from zavod.logs import get_logger
from zavod.entity import Entity
from zavod.meta import Dataset
from zavod.archive import dataset_state_path
from zavod.runtime.lake import manifest_statements_view
from zavod.runtime.manifest import Manifest

log = get_logger(__name__)
View = BaseView[Dataset, Entity]


def get_store(manifest: Manifest, linker: Linker[Entity]) -> "ManifestStore":
    """Open the configured store over the versions pinned by this manifest."""
    if settings.STORE_BACKEND == "redb":
        return RedbLakeStore(manifest, linker)
    if settings.STORE_BACKEND == "duckdb":
        return LakeStore(manifest, linker)
    raise ValueError(f"Unknown ZAVOD_STORE_BACKEND: {settings.STORE_BACKEND}")


class ManifestStore(Store[Dataset, Entity]):
    """Both lake backends construct Zavod entities and log invalid clusters."""

    manifest: Manifest

    def assemble_resolved(self, statements: list[Statement]) -> Entity | None:
        try:
            entity = super().assemble_resolved(statements)
        except InvalidData as inv:
            dbg_stmts = [
                [s.dataset, s.entity_id, s.schema, s.prop, s.value] for s in statements
            ]
            log.error(f"Assemble error: {inv}", statements=dbg_stmts)
            return None
        return entity


class LakeStore(DuckDBBatchStore[Dataset, Entity], ManifestStore):
    """Serve a manifest's pinned dataset versions out of their statement
    artifacts, via DuckDB.

    The store's relation is a plain view over the parquet (or pack) artifacts,
    resolved when the store is created, so the data is scanned exactly once -
    when a `view()` bakes its scoped, canonicalized statement table from it."""

    def __init__(self, manifest: Manifest, linker: Linker[Entity]) -> None:
        # The store holds only per-view materializations of immutable
        # artifacts, so every instance starts from a fresh database file.
        path = dataset_state_path(manifest.scope.name) / "store.duckdb"
        path.unlink(missing_ok=True)
        path.with_name(path.name + ".wal").unlink(missing_ok=True)
        conn = duck.connect(path, memory_mb=settings.STORE_DUCKDB_MEMORY)
        relation = manifest_statements_view(conn, manifest)
        super().__init__(manifest.scope, linker, conn, relation)
        self.manifest = manifest
        self.entity_class = Entity

    def close(self) -> None:
        super().close()
        self.conn.close()


class RedbLakeStore(RedbStore[Dataset, Entity], ManifestStore):
    """Build raw source records and reverse links once for this manifest.

    The temporary index belongs to this store. Separate runs and concurrent
    views never reuse a file built for a different set of dataset versions.
    """

    def __init__(self, manifest: Manifest, linker: Linker[Entity]) -> None:
        self.manifest = manifest
        self._work = TemporaryDirectory(dir=dataset_state_path(manifest.scope.name))
        root = Path(self._work.name)
        path = root / "entities.redb"
        pool = linker.pool if isinstance(linker, NativeLinker) else None
        try:
            with duck.connect(
                root / "input.duckdb", memory_mb=settings.STORE_DUCKDB_MEMORY
            ) as conn:
                relation = manifest_statements_view(conn, manifest)
                # Each lake artifact is ordered by entity_id. A multi-file
                # scan can interleave sources and still needs a global sort.
                grouped = len(manifest.datasets) == 1
                if grouped:
                    conn.execute("SET preserve_insertion_order = true")
                build_from_relation(
                    path, conn, relation, pool=pool, grouped_by_entity=grouped
                )
            super().__init__(manifest.scope, linker, path)
            self.entity_class = Entity
        except BaseException:
            self._work.cleanup()
            raise

    def close(self) -> None:
        try:
            super().close()
        finally:
            self._work.cleanup()
