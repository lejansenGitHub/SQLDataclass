"""Models with the same table name in two schemas keep their own identity.

SQLite emulates schemas by attaching one in-memory database per schema.
"""

import importlib
from collections.abc import Generator
from types import ModuleType
from typing import Any

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.engine import Connection

from sqldataclass import SQLDataclass
from sqldataclass.model import _resolve_forward_ref


@pytest.fixture(scope="module")
def models() -> Generator[ModuleType]:
    """Import the schema models; afterwards remove their tables from the shared metadata."""
    models_module = importlib.import_module("tests.cases.schema_twin_models")
    yield models_module
    for table in list(SQLDataclass.metadata.tables.values()):
        if table.schema in ("live", "archive"):
            SQLDataclass.metadata.remove(table)


@pytest.fixture
def schema_connection() -> Generator[Connection]:
    """Yield a connection to SQLite with the schemas ``live`` and ``archive`` attached."""
    engine = create_engine("sqlite://")

    @event.listens_for(engine, "connect")
    def attach_schemas(dbapi_connection: Any, _connection_record: object) -> None:
        dbapi_connection.execute("ATTACH DATABASE ':memory:' AS live")
        dbapi_connection.execute("ATTACH DATABASE ':memory:' AS archive")

    with engine.begin() as connection:
        yield connection


def _create_tables(connection: Connection, *model_classes: Any) -> None:
    """Create the tables of *model_classes* only."""
    SQLDataclass.metadata.create_all(connection, tables=[model_class.__table__ for model_class in model_classes])


def _create_twin_hero_tables(connection: Connection, models: ModuleType) -> None:
    """Create ``twin_hero`` and ``twin_team`` in both schemas."""
    _create_tables(connection, models.LiveTwinHero, models.LiveTwinTeam, models.ArchiveTwinHero, models.ArchiveTwinTeam)


def test_one_to_many_loads_children_from_own_schema(models: ModuleType, schema_connection: Connection) -> None:
    """A one-to-many relationship reads the children of its own schema, not those of a same-named table."""
    # --- Input ---
    _create_twin_hero_tables(schema_connection, models)
    models.LiveTwinTeam(id=1, name="live team").insert(schema_connection)
    models.LiveTwinHero(id=1, name="live hero", team_id=1).insert(schema_connection)
    models.ArchiveTwinTeam(id=1, name="archive team").insert(schema_connection)
    for hero_id in range(1, 4):
        models.ArchiveTwinHero(id=hero_id, name=f"archive hero {hero_id}", team_id=1).insert(schema_connection)

    # --- Act ---
    team = models.LiveTwinTeam.load_one(schema_connection, where=models.LiveTwinTeam.c.id == 1)

    # --- Assert ---
    assert team is not None
    assert [hero.name for hero in team.heroes] == ["live hero"]


def test_one_to_many_joins_on_foreign_key_to_own_schema(models: ModuleType, schema_connection: Connection) -> None:
    """A child with foreign keys to same-named tables in two schemas joins on the key to the parent's schema."""
    # --- Input ---
    _create_twin_hero_tables(schema_connection, models)
    models.ArchiveTwinTeam(id=1, name="archive team").insert(schema_connection)
    models.LiveTwinTeam(id=2, name="live team").insert(schema_connection)
    models.ArchiveTwinHero(id=1, name="archived hero", team_id=1, origin_team_id=2).insert(schema_connection)

    # --- Act ---
    team = models.ArchiveTwinTeam.load_one(schema_connection, where=models.ArchiveTwinTeam.c.id == 1)

    # --- Assert ---
    assert team is not None
    assert [hero.name for hero in team.heroes] == ["archived hero"]


def test_sti_load_builds_subtypes_of_own_schema(models: ModuleType, schema_connection: Connection) -> None:
    """Two STI hierarchies on same-named tables in two schemas keep their own subtypes."""
    # --- Input ---
    _create_tables(schema_connection, models.LiveTwinVehicle, models.ArchiveTwinVehicle)
    models.LiveTwinCar(name="Civic", doors=4).insert(schema_connection)

    # --- Act ---
    vehicles = models.LiveTwinVehicle.load_all(schema_connection)

    # --- Assert ---
    assert vehicles == [models.LiveTwinCar(id=1, type="car", name="Civic", doors=4)]


def test_implicit_foreign_key_targets_schema_of_related_table(
    models: ModuleType, schema_connection: Connection
) -> None:
    """The generated ``{name}_id`` foreign key points at the related table inside its schema."""
    # --- Input ---
    _create_tables(schema_connection, models.SchemaFkTeam, models.SchemaFkHero)
    models.SchemaFkHero(name="hero", team=models.SchemaFkTeam(name="team")).insert(schema_connection)

    # --- Act ---
    heroes = models.SchemaFkHero.load_all(schema_connection)

    # --- Assert ---
    foreign_key = next(iter(models.SchemaFkHero.__table__.c.team_id.foreign_keys))
    assert foreign_key.target_fullname == "live.schema_fk_team.id"
    assert [(hero.name, hero.team.name if hero.team else None) for hero in heroes] == [("hero", "team")]


def test_jti_child_primary_key_targets_schema_of_parent(models: ModuleType, schema_connection: Connection) -> None:
    """The generated JTI child primary key references the parent table inside its schema."""
    # --- Input ---
    _create_tables(schema_connection, models.SchemaFkPerson, models.SchemaFkEmployee)
    models.SchemaFkEmployee(name="Ada", department="research").insert(schema_connection)

    # --- Act ---
    employees = models.SchemaFkEmployee.load_all(schema_connection)

    # --- Assert ---
    foreign_key = next(iter(models.SchemaFkEmployee.__table__.c.id.foreign_keys))
    assert foreign_key.target_fullname == "live.schema_fk_person.id"
    assert [(employee.name, employee.department) for employee in employees] == [("Ada", "research")]


def test_resolve_forward_ref_finds_schema_models(models: ModuleType) -> None:
    """String targets resolve by ``schema.table``, by the bare table name and by the class name."""
    # --- Assert ---
    assert _resolve_forward_ref("live.twin_hero") is models.LiveTwinHero
    assert _resolve_forward_ref("archive.twin_hero") is models.ArchiveTwinHero
    assert _resolve_forward_ref("schema_fk_team") is models.SchemaFkTeam
    assert _resolve_forward_ref("SchemaFkTeam") is models.SchemaFkTeam
