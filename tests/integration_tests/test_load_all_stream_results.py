"""Tests that ``stream=True`` loads read through a server-side cursor on PostgreSQL, and the default does not.

Requires a running PostgreSQL; the DSN comes from ``SQLDATACLASS_TEST_PG_DSN``, the tests skip without it.
"""

from __future__ import annotations

import os
from collections.abc import Generator

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.engine import Engine
from sqlalchemy.exc import InternalError

from sqldataclass import Field, Relationship, SQLDataclass, from_psycopg, load_all

_DSN = os.environ.get("SQLDATACLASS_TEST_PG_DSN")

pytestmark = pytest.mark.skipif(_DSN is None, reason="SQLDATACLASS_TEST_PG_DSN not set")


class SrTeam(SQLDataclass, table=True):
    __tablename__ = "sr_teams"
    id: int | None = Field(default=None, primary_key=True)
    name: str


class SrHero(SQLDataclass, table=True):
    __tablename__ = "sr_heroes"
    id: int | None = Field(default=None, primary_key=True)
    name: str
    team: SrTeam | None = Relationship()


class SrVehicle(SQLDataclass, table=True):
    __tablename__ = "sr_vehicles"
    __discriminator__ = "type"
    id: int | None = Field(default=None, primary_key=True)
    type: str = ""
    name: str = ""


class SrCar(SrVehicle):
    doors: int | None = None


class SrPerson(SQLDataclass, table=True):
    __tablename__ = "sr_persons"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class SrEmployee(SrPerson, table=True):
    __tablename__ = "sr_employees"
    salary: int = 0


_TABLES = (  # type: ignore[attr-defined]  # __table__ is set by the metaclass
    SrTeam.__table__,
    SrHero.__table__,
    SrVehicle.__table__,
    SrPerson.__table__,
    SrEmployee.__table__,
)


@pytest.fixture
def engine() -> Generator[Engine]:
    """Yield a PostgreSQL engine with three teams, three heroes, two cars and two employees."""
    engine = create_engine(str(_DSN).replace("postgresql://", "postgresql+psycopg://", 1))
    with engine.begin() as connection:
        for table in reversed(_TABLES):
            table.drop(connection, checkfirst=True)
        for table in _TABLES:
            table.create(connection)
        for index in range(3):
            SrHero(name=f"hero {index}", team=SrTeam(name=f"team {index}")).insert(connection)
        SrCar.insert_many(connection, [SrCar(name="Civic", doors=4), SrCar(name="Golf", doors=2)])
        SrEmployee.insert_many(connection, [SrEmployee(name="Ada", salary=10), SrEmployee(name="Bob", salary=20)])
    yield engine
    with engine.begin() as connection:
        for table in reversed(_TABLES):
            table.drop(connection)
    engine.dispose()


def _cursor_kinds(engine: Engine) -> list[str]:
    """Record the cursor class of every SELECT the engine runs from now on."""
    kinds: list[str] = []

    def record(conn: object, cursor: object, statement: str, *arguments: object) -> None:
        if statement.lstrip().upper().startswith("SELECT"):
            kinds.append(type(cursor).__name__)

    event.listen(engine, "before_cursor_execute", record)
    return kinds


def test_bridge_load_all_reads_through_a_client_side_cursor_by_default(engine: Engine) -> None:
    """Without ``stream``, ``load_all(conn, query, cls)`` keeps the client-side cursor."""
    # --- Arrange ---
    kinds = _cursor_kinds(engine)

    # --- Act ---
    with engine.connect() as connection:
        teams = load_all(connection, select(SrTeam.__table__).order_by(SrTeam.c.id), SrTeam)  # type: ignore[attr-defined]  # __table__ is set by the metaclass

    # --- Assert ---
    assert [team.name for team in teams] == ["team 0", "team 1", "team 2"]
    assert kinds == ["Cursor"]


def test_bridge_load_all_with_stream_reads_through_a_server_side_cursor(engine: Engine) -> None:
    """``load_all(conn, query, cls, stream=True)`` inside a transaction declares a server-side cursor."""
    # --- Arrange ---
    kinds = _cursor_kinds(engine)

    # --- Act ---
    with engine.connect() as connection:
        teams = load_all(connection, select(SrTeam.__table__).order_by(SrTeam.c.id), SrTeam, stream=True)  # type: ignore[attr-defined]  # __table__ is set by the metaclass

    # --- Assert ---
    assert [team.name for team in teams] == ["team 0", "team 1", "team 2"]
    assert kinds == ["ServerCursor"]


def test_model_load_all_reads_through_a_client_side_cursor_by_default(engine: Engine) -> None:
    """Without ``stream``, ``Model.load_all`` keeps the client-side cursor."""
    # --- Arrange ---
    kinds = _cursor_kinds(engine)

    # --- Act ---
    with engine.connect() as connection:
        teams = SrTeam.load_all(connection, order_by=SrTeam.c.id)

    # --- Assert ---
    assert [team.name for team in teams] == ["team 0", "team 1", "team 2"]
    assert kinds == ["Cursor"]


def test_model_load_all_with_many_to_one_streams_the_joined_query(engine: Engine) -> None:
    """With ``stream=True`` the joined many-to-one query streams; its targets arrive with each row."""
    # --- Arrange ---
    kinds = _cursor_kinds(engine)

    # --- Act ---
    with engine.connect() as connection:
        heroes = SrHero.load_all(connection, order_by=SrHero.c.id, stream=True)

    # --- Assert ---
    assert [(hero.name, hero.team.name if hero.team else None) for hero in heroes] == [
        ("hero 0", "team 0"),
        ("hero 1", "team 1"),
        ("hero 2", "team 2"),
    ]
    assert kinds[0] == "ServerCursor"


def test_model_load_all_of_single_table_parent_streams_and_keeps_subtypes(engine: Engine) -> None:
    """With ``stream=True`` a polymorphic single-table load streams and still builds each row's subtype."""
    # --- Arrange ---
    kinds = _cursor_kinds(engine)

    # --- Act ---
    with engine.connect() as connection:
        vehicles = SrVehicle.load_all(connection, order_by=SrVehicle.c.id, stream=True)

    # --- Assert ---
    assert [(type(vehicle).__name__, vehicle.name) for vehicle in vehicles] == [("SrCar", "Civic"), ("SrCar", "Golf")]
    assert kinds == ["ServerCursor"]


def test_model_load_all_of_joined_table_child_streams(engine: Engine) -> None:
    """With ``stream=True`` the joined-table inheritance query streams and keeps parent and child columns."""
    # --- Arrange ---
    kinds = _cursor_kinds(engine)

    # --- Act ---
    with engine.connect() as connection:
        employees = SrEmployee.load_all(connection, order_by=SrPerson.c.id, stream=True)

    # --- Assert ---
    assert [(employee.name, employee.salary) for employee in employees] == [("Ada", 10), ("Bob", 20)]
    assert kinds == ["ServerCursor"]


def test_autocommit_connection_with_stream_raises(engine: Engine) -> None:
    """PostgreSQL declares cursors only in a transaction, so ``stream=True`` on autocommit fails loudly."""
    # --- Act / Assert ---
    with (
        engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection,
        pytest.raises(InternalError, match="DECLARE CURSOR can only be used in transaction blocks"),
    ):
        SrTeam.load_all(connection, order_by=SrTeam.c.id, stream=True)


def test_from_psycopg_autocommit_connection_with_stream_raises(engine: Engine) -> None:
    """A caller's psycopg connection in autocommit mode cannot stream either."""
    import psycopg

    # --- Act / Assert ---
    with (
        psycopg.connect(str(_DSN), autocommit=True) as raw_connection,
        pytest.raises(InternalError, match="DECLARE CURSOR can only be used in transaction blocks"),
    ):
        SrTeam.load_all(from_psycopg(raw_connection), order_by=SrTeam.c.id, stream=True)
