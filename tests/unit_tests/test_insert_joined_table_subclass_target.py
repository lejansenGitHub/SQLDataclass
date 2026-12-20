"""A many-to-one target that is a joined-table subclass of the declared target gets its key stored on insert.

A joined-table child is no Python subclass of its parent, so the constructor rejects it as ``team``;
assigning it after construction is the way it gets there.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from sqlalchemy import Connection, create_engine, select

from sqldataclass import Field, Relationship, SQLDataclass


class SubclassTargetTeam(SQLDataclass, table=True):
    __tablename__ = "subclass_target_teams"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class SubclassTargetProTeam(SubclassTargetTeam, table=True):
    __tablename__ = "subclass_target_pro_teams"
    sponsor: str = ""


class SubclassTargetHero(SQLDataclass, table=True):
    __tablename__ = "subclass_target_heroes"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    team: SubclassTargetTeam | None = Relationship()


@pytest.fixture
def conn() -> Iterator[Connection]:
    engine = create_engine("sqlite:///:memory:")
    SQLDataclass.metadata.create_all(
        engine,
        tables=[SubclassTargetTeam.__table__, SubclassTargetProTeam.__table__, SubclassTargetHero.__table__],
    )
    with engine.connect() as connection:
        yield connection
    engine.dispose()


def _hero(name: str, team: SubclassTargetProTeam) -> SubclassTargetHero:
    """Build a hero whose ``team`` is a joined-table child of the declared target."""
    hero = SubclassTargetHero(name=name)
    hero.team = team
    return hero


def _stored_team_ids(conn: Connection) -> dict[str, int | None]:
    """Map each stored hero's name to its ``team_id``."""
    table = SubclassTargetHero.__table__
    return dict(conn.execute(select(table.c.name, table.c.team_id)).tuples().all())


def test_insert_stores_key_of_joined_table_subclass_target(conn: Connection) -> None:
    # --- Arrange ---
    stored_team = SubclassTargetProTeam(name="stored", sponsor="a")
    stored_team.insert(conn)
    unsaved_team = SubclassTargetProTeam(name="unsaved", sponsor="b")

    hero_with_stored = _hero("with stored", stored_team)
    hero_with_unsaved = _hero("with unsaved", unsaved_team)

    # --- Act ---
    hero_with_stored.insert(conn)
    hero_with_unsaved.insert(conn)

    # --- Assert ---
    assert unsaved_team.id is not None
    assert _stored_team_ids(conn) == {"with stored": stored_team.id, "with unsaved": unsaved_team.id}


def test_insert_many_stores_key_of_joined_table_subclass_target(conn: Connection) -> None:
    # --- Arrange ---
    stored_team = SubclassTargetProTeam(name="stored", sponsor="a")
    stored_team.insert(conn)
    unsaved_team = SubclassTargetProTeam(name="unsaved", sponsor="b")
    heroes = [_hero("with stored", stored_team), _hero("with unsaved", unsaved_team)]

    # --- Act ---
    SubclassTargetHero.insert_many(conn, objects=heroes)

    # --- Assert ---
    assert unsaved_team.id is not None
    assert _stored_team_ids(conn) == {"with stored": stored_team.id, "with unsaved": unsaved_team.id}
