"""Single- and joined-table inheritance children see their parent's class-level configuration.

Children are built without the parent in the MRO; class attributes they do not
set themselves (``__default_where__``, a per-model ``bind()``) come from the
parent, and joined-table children add their own write and relationship
metadata to the parent's.
"""

from collections.abc import Generator

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import Connection

from sqldataclass import Field, Relationship, SQLDataclass


class IccVehicle(SQLDataclass, table=True):
    __tablename__ = "icc_vehicle"
    __discriminator__ = "type"
    __default_where__ = lambda: IccVehicle.c.deleted.is_(False)  # noqa: E731  # lambda needed for forward-reference
    id: int | None = Field(default=None, primary_key=True)
    type: str = ""
    name: str = ""
    deleted: bool = False


class IccCar(IccVehicle):
    doors: int | None = None


class IccTeam(SQLDataclass, table=True):
    __tablename__ = "icc_team"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class IccBadge(SQLDataclass, table=True):
    __tablename__ = "icc_badge"
    id: int | None = Field(default=None, primary_key=True)
    person_id: int | None = Field(default=None, foreign_key="icc_person.id")
    label: str = ""


class IccPerson(SQLDataclass, table=True):
    __tablename__ = "icc_person"
    __default_where__ = lambda: IccPerson.c.deleted.is_(False)  # noqa: E731  # lambda needed for forward-reference
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    deleted: bool = False
    revision: int = Field(default=0, server_managed=True, server_default="0")
    settings: dict[str, str] = Field(default_factory=dict)
    team_id: int | None = Field(default=None, foreign_key="icc_team.id")
    team: IccTeam | None = Relationship()
    badges: list[IccBadge] = Relationship()


class IccEmployee(IccPerson, table=True):
    __tablename__ = "icc_employee"
    department: str = ""


class IccAgency(SQLDataclass, table=True):
    __tablename__ = "icc_agency"
    id: int | None = Field(default=None, primary_key=True)


class IccContractor(IccPerson, table=True):
    __tablename__ = "icc_contractor"
    agency: IccAgency | None = Relationship()


_TABLES = (
    IccVehicle.__table__,
    IccTeam.__table__,
    IccPerson.__table__,
    IccBadge.__table__,
    IccEmployee.__table__,
    IccAgency.__table__,
    IccContractor.__table__,
)


def _create_tables(engine: object) -> None:
    """Create only this module's tables (the shared metadata holds ARRAY columns SQLite cannot compile)."""
    for table in _TABLES:
        table.create(engine)  # type: ignore[arg-type]  # SA accepts an Engine here


@pytest.fixture
def conn() -> Generator[Connection]:
    engine = create_engine("sqlite://")
    _create_tables(engine)
    with engine.begin() as connection:
        yield connection
    engine.dispose()


@pytest.fixture
def unbind_models() -> Generator[None]:
    """Remove per-model engines the test binds."""
    yield
    for model in (IccVehicle, IccCar, IccPerson, IccEmployee):
        if "__sqldataclass_engine__" in vars(model):
            delattr(model, "__sqldataclass_engine__")


# --- __default_where__ ---


def test_sti_child_update_and_delete_skip_rows_hidden_by_parent_default_where(conn: Connection) -> None:
    IccCar(name="live").insert(conn)
    IccCar(name="soft-deleted", deleted=True).insert(conn)

    assert [car.name for car in IccCar.load_all(conn)] == ["live"]
    assert IccCar.update({"doors": 3}, conn) == 1
    assert IccCar.delete(conn) == 1
    assert [car.name for car in IccCar.load_all(conn, apply_default_where=False)] == ["soft-deleted"]


def test_jti_child_update_and_delete_skip_rows_hidden_by_parent_default_where(conn: Connection) -> None:
    IccEmployee(name="live").insert(conn)
    IccEmployee(name="soft-deleted", deleted=True).insert(conn)

    assert [employee.name for employee in IccEmployee.load_all(conn)] == ["live"]
    assert IccEmployee.update({"department": "Ops"}, conn) == 1
    assert IccEmployee.delete(conn) == 1
    remaining = IccEmployee.load_all(conn, apply_default_where=False)
    assert [(employee.name, employee.department) for employee in remaining] == [("soft-deleted", "")]


# --- Write metadata of a joined-table child ---


def test_jti_child_inserts_skip_server_managed_column(conn: Connection) -> None:
    IccEmployee(name="single", revision=99).insert(conn)
    IccEmployee.insert_many(conn, objects=[IccEmployee(name="bulk", revision=77)])

    assert conn.exec_driver_sql("SELECT name, revision FROM icc_person").fetchall() == [("single", 0), ("bulk", 0)]


def test_jti_child_update_refuses_server_managed_column(conn: Connection) -> None:
    with pytest.raises(ValueError, match=r"IccEmployee.update\(\) refused: columns \['revision'\] are server_managed"):
        IccEmployee.update({"revision": 5}, conn)


def test_jti_child_to_dict_keeps_parent_dict_column() -> None:
    assert IccEmployee(name="ann", settings={"theme": "dark"}).to_dict()["settings"] == {"theme": "dark"}


# --- Relationships of a joined-table child ---


def test_jti_child_insert_cascades_parent_many_to_one(conn: Connection) -> None:
    employee = IccEmployee(name="emp", team=IccTeam(name="blue"))
    employee.insert(conn)

    assert employee.team_id is not None
    stored = conn.exec_driver_sql("SELECT team_id FROM icc_person WHERE name = 'emp'").scalar_one()
    assert stored == employee.team_id


def test_jti_child_loads_parent_relationships(conn: Connection) -> None:
    IccTeam(id=1, name="red").insert(conn)
    IccEmployee(id=1, name="ann", team_id=1).insert(conn)
    IccBadge(id=1, person_id=1, label="gold").insert(conn)

    loaded = IccEmployee.load_one(conn, where=IccEmployee.c.id == 1)
    assert loaded is not None
    assert loaded.team == IccTeam(id=1, name="red")
    assert loaded.badges == [IccBadge(id=1, person_id=1, label="gold")]
    assert IccEmployee.load_all(conn)[0].team == IccTeam(id=1, name="red")


def test_jti_child_many_to_one_gets_implicit_foreign_key(conn: Connection) -> None:
    contractor = IccContractor(name="ann", agency=IccAgency())
    contractor.insert(conn)

    assert "agency_id" in IccContractor.__table__.c
    assert contractor.agency_id is not None
    loaded = IccContractor.load_one(conn, where=IccContractor.c.id == contractor.id)
    assert loaded is not None
    assert loaded.agency == IccAgency(id=contractor.agency_id)


# --- Per-model bind ---


@pytest.mark.usefixtures("unbind_models")
def test_children_use_engine_bound_on_parent_after_their_definition() -> None:
    model_engine = create_engine("sqlite://")
    _create_tables(model_engine)
    IccVehicle.bind(model_engine)
    IccPerson.bind(model_engine)

    IccCar(name="car").insert()
    IccEmployee(name="employee").insert()

    assert [car.name for car in IccCar.load_all()] == ["car"]
    assert [employee.name for employee in IccEmployee.load_all()] == ["employee"]


@pytest.mark.usefixtures("unbind_models")
def test_child_bind_does_not_rebind_parent() -> None:
    child_engine = create_engine("sqlite://")
    IccCar.bind(child_engine)

    assert vars(IccCar)["__sqldataclass_engine__"] is child_engine
    assert "__sqldataclass_engine__" not in vars(IccVehicle)
