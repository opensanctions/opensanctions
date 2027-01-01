import sys
from pathlib import Path

import click
from followthemoney import Dataset as FTMDataset
from nomenklatura.cache import Cache
from nomenklatura.db import make_session
from nomenklatura.matching import DedupeAlgorithm, DefaultAlgorithm, get_algorithm
from nomenklatura.tui import dedupe_ui, reconcile_ui
from nomenklatura.wikidata.client import WikidataClient
from nomenklatura.wikidata.write import serialize

from zavod.archive import dataset_state_path
from zavod.cli import DatasetInPath, _load_datasets, _load_query, cli, log
from zavod.integration import get_resolver
from zavod.integration.dedupe import (
    EXCLUDE_SCHEMATA,
    blocking_xref,
    explode_cluster,
    merge_entities,
)
from zavod.runtime.manifest import Manifest
from zavod.store import get_store

refresh_option = click.option(
    "-r",
    "--refresh",
    is_flag=True,
    default=False,
    help="Re-pin the latest dataset versions instead of reusing the scope's manifest",
)


@cli.command(
    "xref",
    help=(
        "Generate dedupe candidates from the datasets selected by QUERY. "
        "See https://followthemoney.tech/docs/metadata/#dataset-query-dsl."
    ),
)
@click.argument("query", type=str)
@refresh_option
@click.option("-l", "--limit", type=int, default=10000)
@click.option("-f", "--focus", type=str, multiple=True)
@click.option("-s", "--schema", type=str, default=None)
@click.option("-a", "--algorithm", type=str, default=DefaultAlgorithm.NAME)
@click.option("-t", "--threshold", type=float, default=None)
@click.option("-d", "--discount-internal", "discount_internal", type=float, default=1.0)
@click.option(
    "-x",
    "--exclude-schema",
    "exclude_schemata",
    type=str,
    multiple=True,
    default=EXCLUDE_SCHEMATA,
    help="Schema to leave out of blocking, with its descendants",
)
def xref(
    query: str,
    refresh: bool,
    limit: int,
    threshold: float | None,
    algorithm: str,
    focus: tuple[str, ...] = tuple(),
    schema: str | None = None,
    discount_internal: float = 1.0,
    exclude_schemata: tuple[str, ...] = EXCLUDE_SCHEMATA,
) -> None:
    dataset = _load_query(query)
    with make_session() as session:
        resolver = get_resolver(session)
        resolver.load_into_memory()
        manifest = Manifest.get_transient(dataset, refresh_leaf_versions=refresh)
        store = get_store(manifest, resolver.linker)
        blocking_xref(
            resolver,
            session,
            store,
            dataset_state_path(dataset.name),
            limit=limit,
            auto_threshold=threshold,
            algorithm=algorithm,
            focus_datasets=set(focus),
            schema_range=schema,
            discount_internal=discount_internal,
            exclude_schemata=exclude_schemata,
        )


@cli.command("resolver-prune", help="Remove dedupe candidates from resolver file")
def xref_prune() -> None:
    try:
        with make_session() as session:
            resolver = get_resolver(session)
            resolver.load_into_memory()
            resolver.prune()
    except Exception:
        log.exception("Failed to prune resolver file")
        sys.exit(1)


@cli.command(
    "dedupe",
    help=(
        "Interactively decide xref candidates in the datasets selected by QUERY. "
        "See https://followthemoney.tech/docs/metadata/#dataset-query-dsl."
    ),
)
@click.argument("query", type=str)
@refresh_option
def dedupe(query: str, refresh: bool = False) -> None:
    dataset = _load_query(query)
    with make_session() as session:
        resolver = get_resolver(session)
        resolver.load_into_memory()
        manifest = Manifest.get_transient(dataset, refresh_leaf_versions=refresh)
        store = get_store(manifest, resolver.linker)
        dedupe_ui(
            resolver, session, store, url_base="https://opensanctions.org/entities/%s/"
        )


@cli.command(
    "wikidata-reconcile",
    help="Match dataset persons against Wikidata in a review UI",
)
@click.argument("dataset_paths", type=DatasetInPath, nargs=-1)
@refresh_option
@click.option("--aliases/--no-aliases", default=True)
@click.option("-a", "--algorithm", type=str, default=DedupeAlgorithm.NAME)
@click.option(
    "-o",
    "--output",
    type=click.Path(dir_okay=False, writable=True, path_type=Path),
    default=None,
    help="QuickStatements output path (default: <dataset state>/wikidata.qs)",
)
def wikidata_reconcile(
    dataset_paths: list[Path],
    refresh: bool = False,
    aliases: bool = True,
    algorithm: str = DedupeAlgorithm.NAME,
    output: Path | None = None,
) -> None:
    """Interactively reconcile dataset persons against Wikidata.

    Each Person is presented against its ranked Wikidata search candidates for a
    human decision (confirm / no-match / unsure / create / skip). Confirmed
    matches are written to the resolver, and the run emits a QuickStatements
    batch the operator runs in the QS web UI to enrich the matched items and
    create new ones for unmatched persons. The dataset's own `url` and
    `updated_at` are used as the fallback source and retrieved-on citation for
    statements whose entity lacks a `sourceUrl` of its own.
    """
    dataset = _load_datasets(dataset_paths)
    algorithm_type = get_algorithm(algorithm)
    if algorithm_type is None:
        raise click.UsageError(f"Unknown algorithm: {algorithm}")
    if output is None:
        output = dataset_state_path(dataset.name) / "wikidata.qs"

    session = make_session()
    resolver = get_resolver(session)
    resolver.load_into_memory()
    manifest = Manifest.get_transient(dataset, refresh_leaf_versions=refresh)
    store = get_store(manifest, resolver.linker)

    # Cite the dataset itself when an entity carries no sourceUrl/retrieved date.
    retrieved: str | None = None
    if dataset.model.updated_at is not None:
        retrieved = dataset.model.updated_at.date().isoformat()

    # A throwaway FtM dataset namespaces the shared Wikidata API cache and the
    # candidate-entity projection built by the reconciler.
    wikidata = FTMDataset.make({"name": "wikidata", "title": "Wikidata"})
    cache = Cache(session, wikidata, create=True)
    client = WikidataClient(cache)
    try:
        # reconcile_ui checkpoints the session per judgement, so we don't hold a
        # single transaction open across the UI.
        commands = reconcile_ui(
            resolver,
            session,
            store,
            client,
            wikidata,
            algorithm_type,
            aliases=aliases,
            retrieved=retrieved,
            source_url=dataset.url,
            url_base="https://opensanctions.org/entities/%s/",
        )
    finally:
        # Persist cached API responses and resolver judgements even if the run is
        # cancelled or errors. A plain commit (not a `with`) so a mid-run failure
        # keeps the cache writes rather than rolling them back.
        session.commit()

    output.parent.mkdir(parents=True, exist_ok=True)
    text = serialize(commands)
    if len(text):
        text += "\n"
    output.write_text(text)
    log.info(f"Wrote {len(commands)} QuickStatements commands: {output}")


@cli.command("explode-cluster", help="Destroy a cluster of deduplication matches")
@click.argument("canonical_id", type=str)
def explode(canonical_id: str) -> None:
    with make_session() as session:
        resolver = get_resolver(session)
        resolver.load_into_memory()
        explode_cluster(resolver, canonical_id)


@cli.command("merge-cluster", help="Merge multiple entities as duplicates")
@click.argument("entity_ids", type=str, nargs=-1)
@click.option("-f", "--force", is_flag=True, default=False)
def merge(entity_ids: list[str], force: bool = False) -> None:
    try:
        with make_session() as session:
            resolver = get_resolver(session)
            resolver.load_into_memory()
            merge_entities(resolver, entity_ids, force=force)
    except ValueError as ve:
        log.error(f"Cannot merge: {ve}")
        sys.exit(1)


@cli.command(
    "dedupe-edges",
    help="Merge edge entities that are effectively duplicates in the datasets selected by QUERY",
)
@click.argument("query", type=str)
@refresh_option
def dedupe_edges(query: str, refresh: bool = False) -> None:
    from zavod.integration import edges

    dataset = _load_query(query)
    try:
        with make_session() as session:
            resolver = get_resolver(session)
            resolver.load_into_memory()
            manifest = Manifest.get_transient(dataset, refresh_leaf_versions=refresh)
            store = get_store(manifest, resolver.linker)
            edges.dedupe_edges(resolver, session, store.view(dataset, external=True))
    except Exception:
        log.exception(f"Failed to dedupe edge entities: {query!r}")
        sys.exit(1)
