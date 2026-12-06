"""Tests for single-table inheritance — v0.1.1 redesigned."""

from collections.abc import Generator
from typing import Annotated, Any

import pytest
from sqlalchemy import Text, create_engine, select, text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import IntegrityError

import sqldataclass.model as _model
from sqldataclass import Field, Relationship, SQLDataclass


class InhVehicle(SQLDataclass, table=True):
    __tablename__ = "inh_vehicle"
    __discriminator__ = "type"
    id: int | None = Field(default=None, primary_key=True)
    type: str = ""
    name: str = ""


class InhCar(InhVehicle):
    __discriminator_value__ = "car"
    doors: int | None = None


class InhTruck(InhVehicle):
    __discriminator_value__ = "truck"
    payload: float | None = None


@pytest.fixture
def bound_engine() -> Any:
    engine = create_engine("sqlite:///:memory:")
    SQLDataclass.metadata.create_all(engine)
    SQLDataclass.bind(engine)
    yield engine
    _model._BOUND_ENGINE = None


class TestSingleTableInheritance:
    def test_child_columns_added_to_parent_table(self, bound_engine: Any) -> None:
        col_names = {c.name for c in InhVehicle.__table__.columns}
        assert "doors" in col_names
        assert "payload" in col_names

    def test_child_shares_parent_table(self, bound_engine: Any) -> None:
        assert InhCar.__table__ is InhVehicle.__table__
        assert InhTruck.__table__ is InhVehicle.__table__

    def test_insert_sets_discriminator(self, bound_engine: Any) -> None:
        InhCar(name="Civic", doors=4).insert()
        car = InhCar.load_one(where=InhCar.c.name == "Civic")
        assert car is not None
        assert car.type == "car"

    def test_subtype_load_all_filters(self, bound_engine: Any) -> None:
        InhCar(name="Civic").insert()
        InhCar(name="Model 3").insert()
        InhTruck(name="F-150").insert()

        cars = InhCar.load_all()
        assert len(cars) == 2
        assert all(c.type == "car" for c in cars)

        trucks = InhTruck.load_all()
        assert len(trucks) == 1
        assert trucks[0].type == "truck"

    def test_polymorphic_load_returns_subtypes(self, bound_engine: Any) -> None:
        InhCar(name="Civic", doors=4).insert()
        InhTruck(name="F-150", payload=1000.0).insert()

        all_vehicles = InhVehicle.load_all()
        assert len(all_vehicles) == 2
        types = {type(v).__name__ for v in all_vehicles}
        assert types == {"InhCar", "InhTruck"}

    def test_polymorphic_preserves_subtype_fields(self, bound_engine: Any) -> None:
        InhCar(name="Civic", doors=4).insert()
        InhTruck(name="F-150", payload=500.0).insert()

        all_vehicles = InhVehicle.load_all()
        car = next(v for v in all_vehicles if isinstance(v, InhCar))
        truck = next(v for v in all_vehicles if isinstance(v, InhTruck))
        assert car.doors == 4
        assert truck.payload == 500.0

    def test_subtype_update_scoped(self, bound_engine: Any) -> None:
        InhCar(name="Civic", doors=4).insert()
        InhTruck(name="F-150", payload=1000.0).insert()

        InhCar.update({"doors": 2})
        car = InhCar.load_one(where=InhCar.c.name == "Civic")
        assert car is not None
        assert car.doors == 2
        truck = InhTruck.load_one(where=InhTruck.c.name == "F-150")
        assert truck is not None
        assert truck.payload == 1000.0

    def test_subtype_delete_scoped(self, bound_engine: Any) -> None:
        InhCar(name="Civic").insert()
        InhTruck(name="F-150").insert()

        InhTruck.delete()
        assert len(InhTruck.load_all()) == 0
        assert len(InhCar.load_all()) == 1
        assert len(InhVehicle.load_all()) == 1

    def test_custom_discriminator_value(self, bound_engine: Any) -> None:
        """__discriminator_value__ overrides the default (lowercased class name)."""
        # InhCar has __discriminator_value__ = "car", not "inhcar"
        InhCar(name="Test").insert()
        car = InhCar.load_one(where=InhCar.c.name == "Test")
        assert car is not None
        assert car.type == "car"

    def test_pagination_on_subtype(self, bound_engine: Any) -> None:
        for i in range(5):
            InhCar(name=f"Car_{i}").insert()
        for i in range(3):
            InhTruck(name=f"Truck_{i}").insert()

        cars = InhCar.load_all(limit=2)
        assert len(cars) == 2

        trucks = InhTruck.load_all(limit=10)
        assert len(trucks) == 3


# ---------------------------------------------------------------------------
# STI child columns are built like the columns of a plain table
# ---------------------------------------------------------------------------


class StiOwner(SQLDataclass, table=True):
    __tablename__ = "sti_owner"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class StiVehicle(SQLDataclass, table=True):
    __tablename__ = "sti_vehicle"
    __discriminator__ = "type"
    id: int | None = Field(default=None, primary_key=True)
    type: str = ""
    name: str = Field(default="", unique=True)


class StiCar(StiVehicle):
    """Field options on child columns."""

    vin: str | None = Field(default=None, unique=True, index=True)
    registered_owner_id: int | None = Field(default=None, foreign_key="sti_owner.id")
    notes: str | None = Field(default=None, sa_type=Text)
    registered: str | None = Field(default=None, server_default=text("'never'"))
    display_label: str = Field(default="", column=False)
    audited: str | None = Field(default=None, server_managed=True)


class StiVan(StiVehicle):
    """A string annotation (as under ``from __future__ import annotations``) and an ``Annotated`` hint."""

    doors: "int | None" = None
    seats: Annotated[int | None, "metadata"] = None


class StiBus(StiVehicle):
    specs: dict[str, int] | None = None


class StiDriver(SQLDataclass, table=True):
    __tablename__ = "sti_driver"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class StiTaxi(StiVehicle):
    driver: StiDriver | None = Relationship()


class StiTruck(StiVehicle):
    payload: float | None = None


@pytest.fixture
def sti_conn() -> Generator[Connection]:
    engine = create_engine("sqlite:///:memory:")
    SQLDataclass.metadata.create_all(engine)
    with engine.begin() as connection:
        yield connection


def test_sti_child_column_carries_field_options() -> None:
    """unique, index, foreign_key, sa_type and server_default reach the shared table; column=False adds no column."""
    columns = StiVehicle.__table__.c
    assert columns.vin.unique is True
    assert columns.vin.index is True
    assert [foreign_key.target_fullname for foreign_key in columns.registered_owner_id.foreign_keys] == ["sti_owner.id"]
    assert isinstance(columns.notes.type, Text)
    assert columns.registered.server_default is not None
    assert "display_label" not in columns


def test_sti_child_unique_column_rejects_duplicate(sti_conn: Connection) -> None:
    StiCar(name="first", vin="X1").insert(sti_conn)
    with pytest.raises(IntegrityError, match="UNIQUE constraint failed: sti_vehicle.vin"):
        StiCar(name="second", vin="X1").insert(sti_conn)


def test_sti_child_server_default_and_non_column_field_on_insert(sti_conn: Connection) -> None:
    StiCar(name="civic", display_label="shown only in Python").insert(sti_conn)
    row = sti_conn.execute(select(StiVehicle.__table__).where(StiVehicle.__table__.c.name == "civic")).mappings().one()
    assert row["registered"] == "never"
    assert "display_label" not in row


def test_sti_child_server_managed_column_not_written(sti_conn: Connection) -> None:
    StiCar(name="civic", audited="from Python").insert(sti_conn)
    assert sti_conn.execute(select(StiVehicle.__table__.c.audited)).scalar_one() is None
    with pytest.raises(ValueError, match=r"columns \['audited'\] are server_managed=True"):
        StiCar.update({"audited": "from Python"}, sti_conn)


def test_sti_child_string_and_annotated_hints_get_columns(sti_conn: Connection) -> None:
    StiVan(name="transit", doors=4, seats=9).insert(sti_conn)
    van = StiVan.load_one(sti_conn)
    assert van is not None
    assert (van.doors, van.seats) == (4, 9)


def test_sti_child_dict_value_written_by_insert_and_insert_many(sti_conn: Connection) -> None:
    StiBus(name="citaro", specs={"hp": 300}).insert(sti_conn)
    StiBus.insert_many(sti_conn, objects=[StiBus(name="urbino", specs={"hp": 250})])
    rows = sti_conn.execute(select(StiVehicle.__table__.c.name, StiVehicle.__table__.c.specs)).all()
    assert sorted(rows) == [("citaro", {"hp": 300}), ("urbino", {"hp": 250})]


def test_sti_child_relationship_cascades_and_loads(sti_conn: Connection) -> None:
    """A many-to-one on the child gets its implicit FK column, cascades on insert and loads back."""
    StiTaxi(name="cab", driver=StiDriver(name="Ann")).insert(sti_conn)
    taxi = StiTaxi.load_one(sti_conn)
    assert taxi is not None
    assert taxi.driver is not None
    assert taxi.driver.name == "Ann"


def test_sti_child_insert_many_sets_discriminator(sti_conn: Connection) -> None:
    StiTruck.insert_many(sti_conn, objects=[StiTruck(name="actros"), StiTruck(name="tgx")])
    assert sti_conn.execute(select(StiVehicle.__table__.c.type)).scalars().all() == ["stitruck", "stitruck"]
    assert sorted(truck.name for truck in StiTruck.load_all(sti_conn)) == ["actros", "tgx"]


def test_sti_child_upsert_sets_discriminator(sti_conn: Connection) -> None:
    StiTruck(name="actros", payload=18.0).upsert(sti_conn, index_elements=["name"])
    assert sti_conn.execute(select(StiVehicle.__table__.c.type)).scalar_one() == "stitruck"
    assert [truck.name for truck in StiTruck.load_all(sti_conn)] == ["actros"]


def test_sti_child_unmappable_type_raises_like_a_plain_table() -> None:
    with pytest.raises(TypeError, match="Cannot map Python type"):

        class StiBicycle(StiVehicle):
            frame: object = None
