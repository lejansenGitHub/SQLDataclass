"""Model class bodies without ``from __future__ import annotations`` — SQLite in-memory.

On CPython 3.14 (PEP 649) such a class body holds a lazy annotate function instead of ``__annotations__``.
This module must not add the ``__future__`` import, or it stops testing that path.
"""

import sys
from typing import List

import pytest
from sqlalchemy import create_engine

from sqldataclass import Field, Relationship, SQLDataclass


def test_table_model_maps_every_annotated_field_to_a_column() -> None:
    class LazyHero(SQLDataclass, table=True):
        __tablename__ = "lazy_heroes"
        id: int = Field(primary_key=True)
        name: str

    engine = create_engine("sqlite://")
    LazyHero.__table__.create(engine)
    with engine.begin() as connection:
        LazyHero(id=1, name="a").insert(connection)
        loaded = LazyHero.load_all(connection)

    assert [column.name for column in LazyHero.__table__.columns] == ["id", "name"]
    assert loaded == [LazyHero(id=1, name="a")]


def test_relationships_resolve_and_get_their_implicit_foreign_key_column() -> None:
    class LazyTeam(SQLDataclass, table=True):
        __tablename__ = "lazy_teams"
        id: int = Field(primary_key=True)
        members: list["LazyMember"] = Relationship(back_populates="team")

    class LazyMember(SQLDataclass, table=True):
        __tablename__ = "lazy_members"
        id: int = Field(primary_key=True)
        team: LazyTeam | None = Relationship(back_populates="members")

    assert [column.name for column in LazyTeam.__table__.columns] == ["id"]
    assert [column.name for column in LazyMember.__table__.columns] == ["id", "team_id"]
    assert set(LazyTeam.__relationships__) == {"members"}
    assert set(LazyMember.__relationships__) == {"team"}
    assert "team_id" in LazyMember.__pydantic_fields__


@pytest.mark.skipif(sys.version_info < (3, 14), reason="a bare name defined later is a NameError before PEP 649")
def test_one_to_many_target_defined_later_loads_its_children() -> None:
    class LazyClub(SQLDataclass, table=True):
        __tablename__ = "lazy_clubs"
        id: int = Field(primary_key=True)
        players: list[LazyPlayer] = Relationship(back_populates="club")  # noqa: F821  # resolved lazily (PEP 649)

    class LazyPlayer(SQLDataclass, table=True):
        __tablename__ = "lazy_players"
        id: int = Field(primary_key=True)
        club_id: int | None = Field(default=None, foreign_key="lazy_clubs.id")
        club: LazyClub | None = Relationship(back_populates="players")

    engine = create_engine("sqlite://")
    LazyClub.__table__.create(engine)
    LazyPlayer.__table__.create(engine)
    with engine.begin() as connection:
        LazyClub(id=1).insert(connection)
        LazyPlayer(id=1, club_id=1).insert(connection)
        LazyPlayer(id=2, club_id=1).insert(connection)
        club = LazyClub.load_one(connection, where=LazyClub.c.id == 1)

    assert club is not None
    assert [player.id for player in club.players] == [1, 2]


def test_one_to_many_target_as_typing_forward_ref_loads_its_children() -> None:
    """``typing.List["X"]`` wraps the name in a ``ForwardRef`` on every Python version."""

    class LazyBand(SQLDataclass, table=True):
        __tablename__ = "lazy_bands"
        id: int = Field(primary_key=True)
        musicians: List["LazyMusician"] = Relationship(back_populates="band")  # noqa: UP006

    class LazyMusician(SQLDataclass, table=True):
        __tablename__ = "lazy_musicians"
        id: int = Field(primary_key=True)
        band_id: int | None = Field(default=None, foreign_key="lazy_bands.id")
        band: LazyBand | None = Relationship(back_populates="musicians")

    engine = create_engine("sqlite://")
    LazyBand.__table__.create(engine)
    LazyMusician.__table__.create(engine)
    with engine.begin() as connection:
        LazyBand(id=1).insert(connection)
        LazyMusician(id=1, band_id=1).insert(connection)
        band = LazyBand.load_one(connection, where=LazyBand.c.id == 1)

    assert band is not None
    assert [musician.id for musician in band.musicians] == [1]


def test_single_table_inheritance_child_adds_its_fields_to_the_parent_table() -> None:
    class LazyVehicle(SQLDataclass, table=True):
        __tablename__ = "lazy_vehicles"
        __discriminator__ = "type"
        id: int = Field(primary_key=True)
        type: str = ""

    class LazyCar(LazyVehicle):
        doors: int | None = None

    assert [column.name for column in LazyVehicle.__table__.columns] == ["id", "type", "doors"]
    assert LazyCar(id=1, doors=4).doors == 4


def test_joined_table_inheritance_child_gets_its_own_columns() -> None:
    class LazyPerson(SQLDataclass, table=True):
        __tablename__ = "lazy_persons"
        id: int = Field(primary_key=True)
        name: str = ""

    class LazyEmployee(LazyPerson, table=True):
        __tablename__ = "lazy_employees"
        department: str = ""

    assert [column.name for column in LazyEmployee.__table__.columns] == ["id", "department"]
    assert set(LazyEmployee.__pydantic_fields__) == {"id", "name", "department"}


def test_response_model_keeps_its_own_fields() -> None:
    class LazyAuthor(SQLDataclass, table=True):
        __tablename__ = "lazy_authors"
        id: int = Field(primary_key=True)
        name: str = ""

    class LazyAuthorResponse(LazyAuthor, table=False, exclude={"id"}):
        display_name: str = ""

    assert set(LazyAuthorResponse.__pydantic_fields__) == {"name", "display_name"}
