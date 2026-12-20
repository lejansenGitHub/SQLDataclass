"""Models that reference each other in a module with ``from __future__ import annotations``.

Every annotation is a string here, and each first model points at a class defined after it, so
``get_type_hints`` cannot resolve the class at definition time. The column annotations must still
resolve; only the relationship target stays a forward reference until the first load.
"""

from __future__ import annotations

from collections.abc import Generator

import pytest
from sqlalchemy import Integer, MetaData, String, create_engine
from sqlalchemy.engine import Connection

from sqldataclass import Field, Relationship, SQLDataclass


class CfaTeam(SQLDataclass, table=True):
    __tablename__ = "cfa_teams"
    id: int = Field(primary_key=True)
    name: str
    motto: str | None = None
    heroes: list[CfaHero] = Relationship(back_populates="team")


class CfaHero(SQLDataclass, table=True):
    __tablename__ = "cfa_heroes"
    id: int = Field(primary_key=True)
    name: str
    team_id: int | None = Field(default=None, foreign_key="cfa_teams.id")
    team: CfaTeam | None = Relationship(back_populates="heroes")


class CfaPerson(SQLDataclass, table=True):
    __tablename__ = "cfa_persons"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class CfaManager(CfaPerson, table=True):
    __tablename__ = "cfa_managers"
    department: str = ""
    reports: list[CfaReport] = Relationship()


class CfaReport(SQLDataclass, table=True):
    __tablename__ = "cfa_reports"
    id: int | None = Field(default=None, primary_key=True)
    title: str = ""
    manager_id: int = Field(foreign_key="cfa_managers.id")


@pytest.fixture
def connection() -> Generator[Connection]:
    """Yield an in-memory SQLite connection with the tables of this module."""
    metadata = MetaData()
    for model in (CfaTeam, CfaHero, CfaPerson, CfaManager, CfaReport):
        model.__table__.to_metadata(metadata)
    engine = create_engine("sqlite:///:memory:")
    metadata.create_all(engine)
    with engine.connect() as conn:
        yield conn


def test_columns_resolve_when_relationship_target_is_defined_later() -> None:
    """The model before its relationship target still maps ``int`` and ``str | None`` to columns."""
    columns = CfaTeam.__table__.columns

    assert list(columns.keys()) == ["id", "name", "motto"]
    assert isinstance(columns["id"].type, Integer)
    assert isinstance(columns["name"].type, String)
    assert columns["motto"].nullable is True


def test_one_to_many_target_defined_later_loads(connection: Connection) -> None:
    """``list[CfaHero]`` declared before ``CfaHero`` loads as a one-to-many collection."""
    CfaTeam(id=1, name="Avengers").insert(connection)
    CfaHero(id=1, name="Thor", team_id=1).insert(connection)
    CfaHero(id=2, name="Hulk", team_id=1).insert(connection)

    team = CfaTeam.load_one(connection, where=CfaTeam.c.id == 1)

    assert team is not None
    assert sorted(hero.name for hero in team.heroes) == ["Hulk", "Thor"]


def test_many_to_one_back_to_earlier_model_loads(connection: Connection) -> None:
    """The second model's ``CfaTeam | None`` resolves at definition time and loads the team."""
    CfaTeam(id=1, name="Avengers").insert(connection)
    CfaHero(id=1, name="Thor", team_id=1).insert(connection)

    hero = CfaHero.load_one(connection, where=CfaHero.c.id == 1)

    assert hero is not None
    assert hero.team is not None
    assert hero.team.name == "Avengers"


def test_joined_table_child_one_to_many_target_defined_later_loads(connection: Connection) -> None:
    """A joined-table child whose ``list[CfaReport]`` is declared before ``CfaReport`` loads its reports."""
    manager = CfaManager(name="Alice", department="Engineering")
    manager.insert(connection)
    CfaReport(title="Q1", manager_id=manager.id).insert(connection)  # type: ignore[arg-type]  # id is set after insert
    CfaReport(title="Q2", manager_id=manager.id).insert(connection)  # type: ignore[arg-type]  # id is set after insert

    loaded = CfaManager.load_one(connection, where=CfaManager.c.id == manager.id)

    assert loaded is not None
    assert loaded.department == "Engineering"
    assert sorted(report.title for report in loaded.reports) == ["Q1", "Q2"]


def test_joined_table_child_column_of_undefined_type_names_that_type() -> None:
    """A column type that cannot be resolved is named in the error, not the first resolvable column type."""
    with pytest.raises(TypeError, match="Cannot map Python type 'CfaUndefinedLevel'"):

        class CfaBrokenManager(CfaPerson, table=True):
            __tablename__ = "cfa_broken_managers"
            department: str = ""
            level: CfaUndefinedLevel = 0  # noqa: F821  # deliberately undefined
