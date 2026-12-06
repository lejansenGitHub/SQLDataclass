"""Integration tests — many-to-one targets written as forward references to a model defined later.

No ``from __future__ import annotations`` here: the forward references are spelled out by hand.
"""

import sys
from collections.abc import Generator
from typing import Any

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import Connection, Engine

from sqldataclass import Field, Relationship, SQLDataclass


class FwdUnionHero(SQLDataclass, table=True):
    __tablename__ = "fwd_union_heroes"
    id: int = Field(primary_key=True)
    team_id: int | None = Field(default=None, foreign_key="fwd_union_teams.id")
    team: "FwdUnionTeam | None" = Relationship()


class FwdUnionTeam(SQLDataclass, table=True):
    __tablename__ = "fwd_union_teams"
    id: int = Field(primary_key=True)
    name: str = ""
    heroes: list["FwdUnionHero"] = Relationship()


class FwdBareHero(SQLDataclass, table=True):
    __tablename__ = "fwd_bare_heroes"
    id: int = Field(primary_key=True)
    team_id: int = Field(foreign_key="fwd_bare_teams.id")
    team: "FwdBareTeam" = Relationship()


class FwdBareTeam(SQLDataclass, table=True):
    __tablename__ = "fwd_bare_teams"
    id: int = Field(primary_key=True)
    name: str = ""


class FwdSelfEmployee(SQLDataclass, table=True):
    __tablename__ = "fwd_self_employees"
    id: int = Field(primary_key=True)
    name: str = ""
    manager_id: int | None = Field(default=None, foreign_key="fwd_self_employees.id")
    manager: "FwdSelfEmployee | None" = Relationship(foreign_key="manager_id")


FORWARD_TARGET_PAIRS = [
    pytest.param(FwdUnionHero, FwdUnionTeam, id="string-union-with-none"),
    pytest.param(FwdBareHero, FwdBareTeam, id="bare-string"),
]


@pytest.fixture
def engine() -> Engine:
    engine = create_engine("sqlite:///:memory:")
    SQLDataclass.metadata.create_all(engine)
    return engine


@pytest.fixture
def conn(engine: Engine) -> Generator[Connection]:
    with engine.begin() as connection:
        yield connection


@pytest.mark.parametrize(("hero_cls", "team_cls"), FORWARD_TARGET_PAIRS)
def test_load_all_hydrates_forward_referenced_team(conn: Connection, hero_cls: Any, team_cls: Any) -> None:
    # --- Input ---
    team_cls(id=1, name="Avengers").insert(conn)
    hero_cls(id=1, team_id=1).insert(conn)

    # --- Act ---
    heroes = hero_cls.load_all(conn)

    # --- Assert ---
    assert isinstance(heroes[0].team, team_cls)
    assert heroes[0].team.name == "Avengers"


@pytest.mark.parametrize(("hero_cls", "team_cls"), FORWARD_TARGET_PAIRS)
def test_load_one_hydrates_forward_referenced_team(conn: Connection, hero_cls: Any, team_cls: Any) -> None:
    # --- Input ---
    team_cls(id=1, name="Avengers").insert(conn)
    hero_cls(id=1, team_id=1).insert(conn)

    # --- Act ---
    hero = hero_cls.load_one(conn, where=hero_cls.c.id == 1)

    # --- Assert ---
    assert isinstance(hero.team, team_cls)
    assert hero.team.name == "Avengers"


def test_forward_referenced_team_stays_none_without_foreign_key_value(conn: Connection) -> None:
    # --- Input ---
    FwdUnionTeam(id=1, name="Avengers").insert(conn)
    FwdUnionHero(id=1, team_id=1).insert(conn)
    FwdUnionHero(id=2, team_id=None).insert(conn)

    # --- Act ---
    heroes = FwdUnionHero.load_all(conn, order_by=FwdUnionHero.c.id)

    # --- Assert ---
    assert [hero.team.name if hero.team else None for hero in heroes] == ["Avengers", None]


def test_self_referential_many_to_one_loads_manager(conn: Connection) -> None:
    """The target table is the base table, so the JOIN needs its own alias."""
    # --- Input ---
    FwdSelfEmployee(id=1, name="boss").insert(conn)
    FwdSelfEmployee(id=2, name="worker", manager_id=1).insert(conn)

    # --- Act ---
    employees = FwdSelfEmployee.load_all(conn, order_by=FwdSelfEmployee.c.id)

    # --- Assert ---
    assert [employee.manager.name if employee.manager else None for employee in employees] == [None, "boss"]


def test_load_all_filters_on_target_column(conn: Connection) -> None:
    """The first join of a table stays unaliased, so ``where=`` on a target column filters the JOIN."""
    # --- Input ---
    FwdUnionTeam(id=1, name="Avengers").insert(conn)
    FwdUnionTeam(id=2, name="X-Men").insert(conn)
    FwdUnionHero(id=1, team_id=1).insert(conn)
    FwdUnionHero(id=2, team_id=2).insert(conn)

    # --- Act ---
    heroes = FwdUnionHero.load_all(conn, where=FwdUnionTeam.c.name == "Avengers")

    # --- Assert ---
    assert [(hero.id, hero.team.name if hero.team else None) for hero in heroes] == [(1, "Avengers")]


def test_load_all_orders_by_target_column(conn: Connection) -> None:
    """``order_by=`` on a target column sorts the joined rows, without duplicating them."""
    # --- Input ---
    FwdUnionTeam(id=1, name="X-Men").insert(conn)
    FwdUnionTeam(id=2, name="Avengers").insert(conn)
    FwdUnionHero(id=1, team_id=1).insert(conn)
    FwdUnionHero(id=2, team_id=2).insert(conn)

    # --- Act ---
    heroes = FwdUnionHero.load_all(conn, order_by=FwdUnionTeam.c.name)

    # --- Assert ---
    assert [(hero.id, hero.team.name if hero.team else None) for hero in heroes] == [(2, "Avengers"), (1, "X-Men")]


@pytest.mark.skipif(sys.version_info < (3, 14), reason="a bare name defined later is a NameError before PEP 649")
def test_unquoted_union_target_defined_later_loads(conn: Connection) -> None:
    """On 3.14 ``team: Team | None`` before ``Team`` exists arrives as ``ForwardRef("Team | None")``."""

    class FwdLazyHero(SQLDataclass, table=True):
        __tablename__ = "fwd_lazy_heroes"
        id: int = Field(primary_key=True)
        team_id: int | None = Field(default=None, foreign_key="fwd_lazy_teams.id")
        team: FwdLazyTeam | None = Relationship()  # noqa: F821  # resolved lazily (PEP 649)

    class FwdLazyTeam(SQLDataclass, table=True):
        __tablename__ = "fwd_lazy_teams"
        id: int = Field(primary_key=True)
        name: str = ""

    FwdLazyTeam.__table__.create(conn)
    FwdLazyHero.__table__.create(conn)

    # --- Input ---
    FwdLazyTeam(id=1, name="Avengers").insert(conn)
    FwdLazyHero(id=1, team_id=1).insert(conn)

    # --- Act ---
    hero = FwdLazyHero.load_one(conn, where=FwdLazyHero.c.id == 1)

    # --- Assert ---
    assert isinstance(hero.team, FwdLazyTeam)
    assert hero.team.name == "Avengers"
