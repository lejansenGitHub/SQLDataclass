"""Unit tests for loading through a single-table base: base rows next to subtype columns, rows as subtypes; SQLite."""

from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import create_engine
from sqlalchemy.engine import Connection

from sqldataclass import Field, Relationship, SQLDataclass


class SbGarage(SQLDataclass, table=True):
    __tablename__ = "sb_garages"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class SbVehicle(SQLDataclass, table=True):
    """Base with a many-to-one."""

    __tablename__ = "sb_vehicles"
    __discriminator__ = "type"
    id: int | None = Field(default=None, primary_key=True)
    type: str = "vehicle"
    garage_id: int | None = Field(default=None, foreign_key="sb_garages.id")
    garage: SbGarage | None = Relationship()


class SbCar(SbVehicle):
    doors: int | None = None


class SbPart(SQLDataclass, table=True):
    __tablename__ = "sb_parts"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    machine_id: int = Field(foreign_key="sb_machines.id")


class SbMachine(SQLDataclass, table=True):
    """Base with a collection only."""

    __tablename__ = "sb_machines"
    __discriminator__ = "type"
    id: int | None = Field(default=None, primary_key=True)
    type: str = "machine"
    parts: list[SbPart] = Relationship()


class SbDrill(SbMachine):
    power: int | None = None


class SbTool(SQLDataclass, table=True):
    """Base without relationships."""

    __tablename__ = "sb_tools"
    __discriminator__ = "type"
    id: int | None = Field(default=None, primary_key=True)
    type: str = "tool"


class SbHammer(SbTool):
    weight: int | None = None


@contextmanager
def _connection() -> Iterator[Connection]:
    """Connection to a fresh in-memory database.

    Garage 1; vehicle 1 (a plain vehicle) and car 2 with 4 doors, both in garage 1; machine 1 and drill 2 with
    power 3, the drill with part "bit"; tool 1 and hammer 2 of weight 5.
    """
    engine = create_engine("sqlite:///:memory:")
    tables = [SbGarage.__table__, SbVehicle.__table__, SbMachine.__table__, SbPart.__table__, SbTool.__table__]
    SQLDataclass.metadata.create_all(engine, tables=tables)
    try:
        with engine.connect() as conn:
            SbGarage(name="north").insert(conn)
            SbVehicle(garage_id=1).insert(conn)
            SbCar(doors=4, garage_id=1).insert(conn)
            SbMachine().insert(conn)
            SbDrill(power=3).insert(conn)
            SbPart(name="bit", machine_id=2).insert(conn)
            SbTool().insert(conn)
            SbHammer(weight=5).insert(conn)
            yield conn
    finally:
        engine.dispose()


def test_base_without_relationships_loads_base_rows_next_to_subtype_columns() -> None:
    """A base row loads although the shared table has subtype columns; the subtype row loads as the subtype."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        tools = SbTool.load_all(conn, order_by=SbTool.c.id)
        hammer = SbTool.load_one(conn, where=SbTool.c.id == 2)

    # --- Assert ---
    assert tools == [SbTool(id=1, type="tool"), SbHammer(id=2, type="sbhammer", weight=5)]
    assert hammer == SbHammer(id=2, type="sbhammer", weight=5)


def test_base_with_many_to_one_loads_each_row_as_its_subtype() -> None:
    """The joined load builds the base row as the base and the car row as a car, both with their garage."""
    # --- Arrange ---
    garage = SbGarage(id=1, name="north")

    with _connection() as conn:
        # --- Act ---
        vehicles = SbVehicle.load_all(conn, order_by=SbVehicle.c.id)
        car = SbVehicle.load_one(conn, where=SbVehicle.c.id == 2)

    # --- Assert ---
    assert vehicles == [
        SbVehicle(id=1, type="vehicle", garage_id=1, garage=garage),
        SbCar(id=2, type="sbcar", garage_id=1, garage=garage, doors=4),
    ]
    assert car == SbCar(id=2, type="sbcar", garage_id=1, garage=garage, doors=4)


def test_base_with_skipped_many_to_one_loads_each_row_as_its_subtype() -> None:
    """``relationships=set()`` keeps the subtypes too."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        vehicles = SbVehicle.load_all(conn, order_by=SbVehicle.c.id, relationships=set())

    # --- Assert ---
    assert vehicles == [
        SbVehicle(id=1, type="vehicle", garage_id=1),
        SbCar(id=2, type="sbcar", garage_id=1, doors=4),
    ]


def test_base_with_collection_loads_each_row_as_its_subtype() -> None:
    """A base whose only relationship is a collection builds each row as its subtype, with its children."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        machines = SbMachine.load_all(conn, order_by=SbMachine.c.id)
        drill = SbMachine.load_one(conn, where=SbMachine.c.id == 2)

    # --- Assert ---
    drill_with_part = SbDrill(id=2, type="sbdrill", power=3, parts=[SbPart(id=1, name="bit", machine_id=2)])
    assert machines == [SbMachine(id=1, type="machine", parts=[]), drill_with_part]
    assert drill == drill_with_part
