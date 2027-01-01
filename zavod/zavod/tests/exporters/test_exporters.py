import uuid
from collections.abc import Mapping
from csv import DictReader
from datetime import datetime
from json import load, loads
from types import MappingProxyType

import pytest
import structlog
from followthemoney import Statement, ValueEntity
from followthemoney.cli.util import path_entities
from followthemoney.statement import CSV, read_path_statements
from nomenklatura import Resolver
from nomenklatura.judgement import Judgement
from structlog.testing import capture_logs

from zavod import settings
from zavod.archive import (
    ISSUES_FILE,
    clear_data_path,
    dataset_artifact_directory,
    dataset_artifact_path,
)
from zavod.crawl import crawl_dataset
from zavod.entity import Entity
from zavod.exporters import export_dataset
from zavod.exporters.common import Exporter, ExportView
from zavod.exporters.ftm import FtMExporter
from zavod.exporters.names import NamesExporter
from zavod.exporters.simplecsv import SimpleCSVExporter
from zavod.exporters.statements import StatementsCSVExporter
from zavod.logs import configure_logging, reset_logging
from zavod.meta import Dataset, get_catalog, load_dataset_from_path
from zavod.runtime.resources import DatasetResources
from zavod.runtime.statistics import Statistics
from zavod.tests.conftest import COLLECTION_YML, DATASET_2_YML
from zavod.tests.exporters.util import harnessed_export
from zavod.tests.util import (
    finish_statements,
    get_test_store,
    get_test_view,
    make_context,
)

TIME_SECONDS_FMT = "%Y-%m-%dT%H:%M:%S"

# Every RECORD_TYPE the Senzing exporter can emit (zavod/exporters/senzing.py).
# testdataset1 only holds Person/Organization, but the set must track the code.
SENZING_RECORD_TYPES = {
    "PERSON",
    "ORGANIZATION",
    "AIRCRAFT",
    "VESSEL",
    "VEHICLE",
}

default_exports = {
    "entities.ftm.json",
    "names.txt",
    "senzing.json",
    "source.csv",
    "targets.nested.json",
    "targets.simple.csv",
}


def emit_entity(
    ds: Dataset,
    schema: str,
    id_: str | None = None,
    properties: Mapping[str, list[str]] = MappingProxyType({}),
) -> Entity:
    context = make_context(ds)
    context.begin()

    entity = Entity.from_data(
        context.dataset,
        {"schema": schema, "id": id_ or uuid.uuid4(), "properties": dict(properties)},
    )
    context.emit(entity)

    finish_statements(context)
    context.close()
    return entity


def export(dataset: Dataset) -> None:
    store = get_test_store(dataset)
    try:
        export_dataset(dataset, settings.RUN_VERSION, store)
    finally:
        store.close()


def read_exported_entities(dataset: Dataset) -> list[ValueEntity]:
    dataset_path = dataset_artifact_directory(dataset.name, settings.RUN_VERSION)
    return list(path_entities(dataset_path / "entities.ftm.json", ValueEntity))


def test_export(testdataset1: Dataset):
    dataset_path = dataset_artifact_directory(testdataset1.name, settings.RUN_VERSION)
    clear_data_path(testdataset1.name)

    crawl_dataset(testdataset1, settings.RUN_VERSION)
    export(testdataset1)

    # it parses and finds expected number of entities
    assert len(read_exported_entities(testdataset1)) == 12

    with open(dataset_path / "index.json") as index_file:
        index = load(index_file)
        assert index["name"] == testdataset1.name
        assert index["entity_count"] == 12
        assert index["target_count"] == 6
        resources = {r["name"] for r in index["resources"]}
        for r in default_exports:
            assert r in resources

    with open(dataset_path / "names.txt") as names_file:
        names = names_file.readlines()
        # it contains a couple of expected names
        assert "Jakob Maria Mierscheid\n" in names
        assert "Johnny Doe\n" in names

    with open(dataset_path / "resources.json") as resources_file:
        resources = {r["name"] for r in load(resources_file)["resources"]}
        for r in default_exports:
            assert r in resources

    with open(dataset_path / "senzing.json") as senzing_file:
        entities = [loads(line) for line in senzing_file]
        assert len(entities) == 8
        # RECORD_TYPE is a feature inside the single-list FEATURES schema, like every
        # other feature; only DATA_SOURCE/RECORD_ID/LAST_CHANGE/URL stay top-level.
        for ent in entities:
            record_types = [
                f["RECORD_TYPE"] for f in ent["FEATURES"] if "RECORD_TYPE" in f
            ]
            assert len(record_types) == 1, record_types
            assert record_types[0] in SENZING_RECORD_TYPES

    with open(dataset_path / "statistics.json") as statistics_file:
        statistics = load(statistics_file)
        assert statistics["entity_count"] == 12
        assert statistics["target_count"] == 6

    with open(dataset_path / "targets.nested.json") as targets_nested_file:
        targets = [loads(r) for r in targets_nested_file]
        assert len(targets) == 6
        for target in targets:
            assert target["schema"] in {"Person", "Organization", "Company"}

    with open(dataset_path / "targets.simple.csv") as targets_simple_file:
        targets = list(DictReader(targets_simple_file))
        assert len(targets) == 6
        assert "Oswell E. Spencer" in {t["name"] for t in targets}


def test_minimal_export_config(testdataset2: Dataset):
    """Test export when dataset.exporters is empty list"""
    dataset_path = dataset_artifact_directory(testdataset2.name, settings.RUN_VERSION)
    clear_data_path(testdataset2.name)

    crawl_dataset(testdataset2, settings.RUN_VERSION)
    export(testdataset2)

    with open(dataset_path / "index.json") as index_file:
        index = load(index_file)
        resources = {r["name"] for r in index["resources"]}
        for r in default_exports:
            assert r not in resources

    with open(dataset_path / "resources.json") as resources_file:
        resources = {r["name"] for r in load(resources_file)["resources"]}
        for r in default_exports:
            assert r not in resources

    # make sure the stats are still written:
    with open(dataset_path / "statistics.json") as statistics_file:
        statistics = load(statistics_file)
        assert statistics["entity_count"] == 18


def test_custom_export_config(testdataset2_export: Dataset):
    """Test export when dataset.exporters has custom exports listed"""
    dataset_path = dataset_artifact_directory(
        testdataset2_export.name, settings.RUN_VERSION
    )
    clear_data_path(testdataset2_export.name)

    crawl_dataset(testdataset2_export, settings.RUN_VERSION)
    export(testdataset2_export)

    with open(dataset_path / "index.json") as index_file:
        index = load(index_file)
        resources = {r["name"] for r in index["resources"]}
        for r in ("names.txt", "securities.csv"):
            assert r in resources
        for r in default_exports - {"names.txt", "securities.csv"}:
            assert r not in resources

    with open(dataset_path / "resources.json") as resources_file:
        resources = {r["name"] for r in load(resources_file)["resources"]}
        for r in ("names.txt", "securities.csv"):
            assert r in resources
        for r in default_exports - {"names.txt", "securities.csv"}:
            assert r not in resources


def test_ftm(testdataset1: Dataset):
    clear_data_path(testdataset1.name)

    crawl_dataset(testdataset1, settings.RUN_VERSION)
    harnessed_export(FtMExporter, testdataset1)

    entities = read_exported_entities(testdataset1)
    for entity in entities:
        # Fail if incorrect format
        assert entity.first_seen is not None
        datetime.strptime(entity.first_seen, TIME_SECONDS_FMT)
        assert entity.last_seen is not None
        datetime.strptime(entity.last_seen, TIME_SECONDS_FMT)
        assert entity.last_change is not None
        datetime.strptime(entity.last_change, TIME_SECONDS_FMT)
        assert entity.datasets == {"testdataset1"}

    john = [e for e in entities if e.id == "osv-john-doe"][0]
    assert john.get("name") == ["John Doe"]

    fam = [
        e for e in entities if e.id == "osv-eb0a27f226377001807c04a1ca7de8502cf4d0cb"
    ][0]
    assert fam.schema.name == "Family"


def test_ftm_referents(testdataset1: Dataset, resolver: Resolver[Entity]):
    clear_data_path(testdataset1.name)

    identifier = resolver.decide(
        "osv-john-doe", "osv-johnny-does", Judgement.POSITIVE, user="test"
    )
    testdataset1.resolve = True
    crawl_dataset(testdataset1, settings.RUN_VERSION)
    harnessed_export(FtMExporter, testdataset1, linker=resolver.linker)

    entities = read_exported_entities(testdataset1)
    assert len(entities) == 11

    john = [e for e in entities if e.id == identifier][0]
    john_dict = john.to_dict()
    assert len(john_dict["referents"]) == 2
    assert "osv-johnny-does" in john_dict["referents"]
    assert "osv-john-doe" in john_dict["referents"]
    assert str(identifier) not in john_dict["referents"]
    assert len(john_dict["datasets"]) == 1
    assert "testdataset1" in john_dict["datasets"]

    # Dedupe against an entity from another dataset.
    # The entity ID is included as referent but is not included in the export.

    dataset2 = load_dataset_from_path(DATASET_2_YML)
    assert dataset2 is not None
    collection = load_dataset_from_path(COLLECTION_YML)
    assert collection is not None
    crawl_dataset(dataset2, settings.RUN_VERSION)
    other_dataset_id = "td2-freddie-bloggs"
    harnessed_export(FtMExporter, collection, linker=resolver.linker)
    entities = read_exported_entities(collection)
    assert len(entities) == 29

    resolver.decide("osv-john-doe", other_dataset_id, Judgement.POSITIVE, user="test")
    clear_data_path(collection.name)
    harnessed_export(FtMExporter, collection, linker=resolver.linker)
    entities = read_exported_entities(collection)
    assert len(entities) == 28  # After deduplication there's one less entity
    assert [] == [e for e in entities if e.id == other_dataset_id]

    john = [e for e in entities if e.id == identifier][0]
    john_dict = john.to_dict()
    assert "osv-johnny-does" in john_dict["referents"]
    assert "osv-john-doe" in john_dict["referents"]
    assert other_dataset_id in john_dict["referents"]
    assert len(john_dict["datasets"]) == 2
    assert collection.name not in john_dict["datasets"]


def test_names(testdataset1: Dataset):
    dataset_path = dataset_artifact_directory(testdataset1.name, settings.RUN_VERSION)
    clear_data_path(testdataset1.name)

    crawl_dataset(testdataset1, settings.RUN_VERSION)
    harnessed_export(NamesExporter, testdataset1)

    with open(dataset_path / "names.txt") as names_file:
        names = names_file.readlines()

    # it contains a couple of expected names
    assert "Jakob Maria Mierscheid\n" in names
    assert "Johnny Doe\n" in names
    assert "Jane Doe\n" in names  # Family member
    assert len(names) == 14


def test_targets_simple(testdataset1: Dataset):
    dataset_path = dataset_artifact_directory(testdataset1.name, settings.RUN_VERSION)
    clear_data_path(testdataset1.name)

    crawl_dataset(testdataset1, settings.RUN_VERSION)
    harnessed_export(SimpleCSVExporter, testdataset1)

    with open(dataset_path / "targets.simple.csv") as csv_file:
        reader = DictReader(csv_file)
        rows = list(reader)

    john = [r for r in rows if r["id"] == "osv-john-doe"][0]
    # Some people probably assume column order even though they ideally shouldn't
    assert list(john.keys()) == [
        "id",
        "schema",
        "name",
        "aliases",
        "birth_date",
        "countries",
        "addresses",
        "identifiers",
        "sanctions",
        "phones",
        "emails",
        "program_ids",
        "dataset",
        "first_seen",
        "last_seen",
        "last_change",
    ]
    assert john == {
        "id": "osv-john-doe",
        "schema": "Person",
        "name": "John Doe",
        "aliases": "",
        "birth_date": "1975",
        "countries": "us",
        "addresses": "",
        "identifiers": "",
        "sanctions": "",
        "phones": "",
        "emails": "",
        "program_ids": "ZZ-TEST1;ZZ-TEST2",
        "dataset": "OpenSanctions Validation Dataset",  # Dataset title
        "first_seen": settings.RUN_TIME_ISO,  # Seconds string format
        "last_seen": settings.RUN_TIME_ISO,
        "last_change": settings.RUN_TIME_ISO,
    }
    # Assert the dates above are in the expected format
    datetime.strptime(settings.RUN_TIME_ISO, TIME_SECONDS_FMT)


def test_statements(testdataset1: Dataset):
    dataset_path = dataset_artifact_directory(testdataset1.name, settings.RUN_VERSION)
    clear_data_path(testdataset1.name)

    crawl_dataset(testdataset1, settings.RUN_VERSION)
    harnessed_export(StatementsCSVExporter, testdataset1)

    path = dataset_path / "statements.csv"
    statements = list(read_path_statements(path, CSV))
    assert len([s.canonical_id for s in statements if s.prop == "name"]) == 8
    country_props = {"jurisdiction", "nationality"}
    assert len([s.canonical_id for s in statements if s.prop in country_props]) == 8
    assert len([s.canonical_id for s in statements if s.prop == Statement.BASE]) == 0


def test_statements_preserves_consolidated_removals() -> None:
    """Statements export must include all original statements, including name
    variants removed from the consolidated view (e.g. case-normalised duplicates
    across two datasets)."""
    catalog = get_catalog()
    ds_a = Dataset({"name": "test_stmts_ds_a"})
    ds_b = Dataset({"name": "test_stmts_ds_b"})
    collection = Dataset(
        {
            "name": "test_stmts_collection",
            "children": [ds_a.name, ds_b.name],
            "exports": ["statements.csv", "entities.ftm.json"],
        }
    )
    catalog.add(ds_a)
    catalog.add(ds_b)
    catalog.add(collection)

    emit_entity(ds_a, "Person", id_="person-stmts-1", properties={"name": ["John Doe"]})
    emit_entity(ds_b, "Person", id_="person-stmts-1", properties={"name": ["JOHN DOE"]})

    export(collection)

    dataset_path = dataset_artifact_directory(collection.name, settings.RUN_VERSION)

    # Statements export must contain both the original variants, even though
    # consolidation removes "JOHN DOE" as a case-duplicate of "John Doe".
    stmts = list(read_path_statements(dataset_path / "statements.csv", CSV))
    name_values = {
        s.value
        for s in stmts
        if s.prop == "name" and s.canonical_id == "person-stmts-1"
    }
    assert "John Doe" in name_values, name_values
    assert "JOHN DOE" in name_values, name_values

    # FTM export must still show only the consolidated (better-cased) name.
    entities = read_exported_entities(collection)
    person = next(e for e in entities if e.id == "person-stmts-1")
    assert person.get("name") == ["John Doe"]


def test_statements_preserves_removals_of_looked_up_neighbours() -> None:
    """Statements export must include all original statements of an entity
    even when an earlier entity's export looked it up and consolidated it.

    The traversal runs in canonical id order, so the target "a-person" is
    exported first, and its nested export looks up its address "z-address"
    while the address is still waiting for its own turn in the batch."""
    catalog = get_catalog()
    # One dataset per entity: emit_entity runs a whole crawl of its dataset.
    ds_person = Dataset({"name": "test_stmts_nb_ds_person"})
    ds_a = Dataset({"name": "test_stmts_nb_ds_a"})
    ds_b = Dataset({"name": "test_stmts_nb_ds_b"})
    collection = Dataset(
        {
            "name": "test_stmts_nb_collection",
            "children": [ds_person.name, ds_a.name, ds_b.name],
            "exports": ["statements.csv", "targets.nested.json"],
        }
    )
    catalog.add(ds_person)
    catalog.add(ds_a)
    catalog.add(ds_b)
    catalog.add(collection)

    emit_entity(
        ds_person,
        "Person",
        id_="a-person",
        properties={
            "name": ["Jane Doe"],
            "topics": ["sanction"],
            "addressEntity": ["z-address"],
        },
    )
    emit_entity(
        ds_a,
        "Address",
        id_="z-address",
        properties={"full": ["1 Main Street"], "modifiedAt": ["2023-01-01"]},
    )
    emit_entity(
        ds_b,
        "Address",
        id_="z-address",
        properties={"full": ["1 Main Street"], "modifiedAt": ["2024-01-01"]},
    )

    export(collection)

    # Consolidation keeps only the latest modifiedAt, drops some equivalent names, etc,
    # but the statements export must maintain all original statements.
    dataset_path = dataset_artifact_directory(collection.name, settings.RUN_VERSION)
    stmts = list(read_path_statements(dataset_path / "statements.csv", CSV))
    modified = {
        s.value
        for s in stmts
        if s.prop == "modifiedAt" and s.canonical_id == "z-address"
    }
    assert modified == {"2023-01-01", "2024-01-01"}, modified


def test_consolidate_names_never_remove_ofac_names():
    ds_high_quality = Dataset({"name": "us_ofac_sdn"})
    ds_low_quality = Dataset({"name": "xx_garbage"})
    collection = Dataset(
        {"name": "sanctions", "children": [ds_high_quality.name, ds_low_quality.name]}
    )
    # Need to do the catalog dance, otherwise iterating the children will not work.
    catalog = get_catalog()
    catalog.add(ds_high_quality)
    catalog.add(ds_low_quality)
    catalog.add(collection)

    emit_entity(
        ds_high_quality, "Person", id_="john-doe", properties={"name": ["The Tiger"]}
    )
    # We need at least one "strong" name ("John Doe" in this case) for the name -> weakAlias demotion to trigger
    emit_entity(
        ds_low_quality,
        "Person",
        id_="john-doe",
        properties={
            "name": ["John Doe", "Tigger"],
            "weakAlias": ["Tigger", "The Tiger"],
        },
    )

    export(collection)
    entities = read_exported_entities(collection)

    assert len(entities) == 1
    assert entities[0].id == "john-doe"
    # "The Tiger" is not demoted because it's a name in us_ofac_sdn
    assert set(entities[0].get("name")) == {"John Doe", "The Tiger"}
    # "Tigger" is demoted (even though it's a name in xx_garbage) because it's a weakAlias in xx_garbage
    assert set(entities[0].get("weakAlias")) == {"Tigger", "The Tiger"}


class NoOutputExporter(Exporter):
    """An exporter that never writes its file."""

    TITLE = "Broken exporter"
    FILE_NAME = "broken.json"
    MIME_TYPE = "application/json"

    def feed(self, entity: Entity, view: ExportView) -> None:
        pass


def test_exporter_missing_output_raises(testdataset1: Dataset):
    """An exporter that fails to produce its file must fail the export rather
    than log a warning, so a broken exporter never yields a published dataset
    with a silently missing artifact."""
    clear_data_path(testdataset1.name)
    crawl_dataset(testdataset1, settings.RUN_VERSION)
    context = make_context(testdataset1)
    context.begin()
    view = get_test_view(testdataset1)
    exporter = NoOutputExporter(context, Statistics())
    exporter.setup()
    assert not exporter.path.exists()
    with pytest.raises(FileNotFoundError):
        exporter.finish(view)
    context.close()
    view.store.close()

    # Nothing was registered for publication:
    names = {r.name for r in DatasetResources(testdataset1, context.version).all()}
    assert NoOutputExporter.FILE_NAME not in names


def test_unknown_exporter_logs_error() -> None:
    """A misspelt name in a dataset's exports is logged as an error but does
    not fail the run: the statements and the remaining exports are still
    published, so their consumers still benefit from the update."""
    catalog = get_catalog()
    dataset = Dataset(
        {"name": "test_bad_exports", "exports": ["entities.ftm.jsn", "names.txt"]}
    )
    catalog.add(dataset)
    emit_entity(dataset, "Person", id_="bad-exports-1", properties={"name": ["Jo"]})

    with capture_logs() as cap_logs:
        export(dataset)

    errors = [
        entry
        for entry in cap_logs
        if entry.get("log_level") == "error"
        and "entities.ftm.jsn" in entry.get("event", "")  # jsn is the typo
    ]
    assert len(errors) == 1, cap_logs

    # The other exports and the index are still produced:
    dataset_path = dataset_artifact_directory(dataset.name, settings.RUN_VERSION)
    assert (dataset_path / "names.txt").is_file()
    assert (dataset_path / "statistics.json").is_file()
    with open(dataset_path / "index.json") as fh:
        resources = {r["name"] for r in load(fh)["resources"]}
    assert resources == {"names.txt"}


def test_export_view_failure_is_an_issue(testdataset1: Dataset) -> None:
    """A view that fails to build is an export error, so it must show up in
    the version's issues and not only in the process log."""
    # The issue writer is a structlog processor, so logging must be configured.
    # Cached loggers would keep it after the test and bypass capture_logs() in
    # later tests.
    logger = configure_logging()
    structlog.configure(cache_logger_on_first_use=False)
    try:
        _export_with_failing_view(testdataset1)
    finally:
        reset_logging(logger)
        structlog.reset_defaults()


def _export_with_failing_view(testdataset1: Dataset) -> None:
    clear_data_path(testdataset1.name)
    crawl_dataset(testdataset1, settings.RUN_VERSION)
    store = get_test_store(testdataset1)

    def fail_view(*args: object, **kwargs: object) -> None:
        raise RuntimeError("Out of Memory Error")

    store.view = fail_view  # type: ignore[method-assign,assignment]
    with pytest.raises(RuntimeError):
        export_dataset(testdataset1, settings.RUN_VERSION, store)
    store.close()

    path = dataset_artifact_path(testdataset1.name, settings.RUN_VERSION, ISSUES_FILE)
    with open(path) as fh:
        issues = load(fh)["issues"]
    messages = [i["message"] for i in issues if i["level"] == "error"]
    assert any("Out of Memory Error" in m for m in messages), issues
