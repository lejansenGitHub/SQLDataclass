"""Tests that ``Model.insert_many`` cascades many-to-one targets and sets foreign keys like ``insert()``."""

from __future__ import annotations

from collections.abc import Generator

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.engine import Connection

from sqldataclass import Field, Relationship, SQLDataclass


class ImLeague(SQLDataclass, table=True):
    __tablename__ = "im_leagues"
    id: int | None = Field(default=None, primary_key=True)
    name: str


class ImTeam(SQLDataclass, table=True):
    __tablename__ = "im_teams"
    id: int | None = Field(default=None, primary_key=True)
    name: str
    league: ImLeague | None = Relationship()


class ImHero(SQLDataclass, table=True):
    __tablename__ = "im_heroes"
    id: int | None = Field(default=None, primary_key=True)
    name: str
    team: ImTeam | None = Relationship()


class ImCatalogA(SQLDataclass, table=True):
    __tablename__ = "im_catalog_a"
    id: int | None = Field(default=None, primary_key=True)
    label: str


class ImCatalogB(SQLDataclass, table=True):
    __tablename__ = "im_catalog_b"
    id: int | None = Field(default=None, primary_key=True)
    label: str


class ImItem(SQLDataclass, table=True):
    __tablename__ = "im_items"
    id: int | None = Field(default=None, primary_key=True)
    category: str
    a_id: int | None = Field(default=None, foreign_key="im_catalog_a.id")
    b_id: int | None = Field(default=None, foreign_key="im_catalog_b.id")
    variant: ImCatalogA | ImCatalogB | None = Relationship(
        discriminator="category",
        polymorphic_fks={"A": ("a_id", ImCatalogA), "B": ("b_id", ImCatalogB)},
    )


@pytest.fixture
def connection() -> Generator[Connection]:
    """Yield a connection to an in-memory SQLite database with the test tables."""
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        for model in (ImLeague, ImTeam, ImHero, ImCatalogA, ImCatalogB, ImItem):
            model.__table__.create(connection)  # type: ignore[attr-defined]  # __table__ is set by the metaclass
        yield connection


def _hero_teams(connection: Connection) -> list[tuple[str, str | None]]:
    """Each stored hero's name with its team's name."""
    heroes = ImHero.load_all(connection, order_by=ImHero.c.id)
    return [(hero.name, hero.team.name if hero.team else None) for hero in heroes]


def test_insert_many_sets_the_foreign_key_of_a_stored_target(connection: Connection) -> None:
    """A target that already has a primary key is linked, not dropped."""
    # --- Arrange ---
    avengers = ImTeam(name="Avengers")
    avengers.insert(connection)

    # --- Act ---
    ImHero.insert_many(connection, objects=[ImHero(name="Thor", team=avengers), ImHero(name="Loki")])

    # --- Assert ---
    assert _hero_teams(connection) == [("Thor", "Avengers"), ("Loki", None)]


def test_insert_many_inserts_each_new_target_once(connection: Connection) -> None:
    """New targets shared by several objects are inserted once and linked from all of them."""
    # --- Arrange ---
    avengers = ImTeam(name="Avengers")
    guardians = ImTeam(name="Guardians")
    heroes = [
        ImHero(name="Thor", team=avengers),
        ImHero(name="Groot", team=guardians),
        ImHero(name="Hulk", team=avengers),
    ]

    # --- Act ---
    ImHero.insert_many(connection, objects=heroes)

    # --- Assert ---
    assert _hero_teams(connection) == [("Thor", "Avengers"), ("Groot", "Guardians"), ("Hulk", "Avengers")]
    assert sorted(team.name for team in ImTeam.load_all(connection)) == ["Avengers", "Guardians"]


def test_insert_many_inserts_new_targets_in_one_statement_per_class(connection: Connection) -> None:
    """Targets go in one bulk execute, not one INSERT per object (how the driver splits it is its business)."""
    # --- Arrange ---
    heroes = [ImHero(name=f"hero {index}", team=ImTeam(name=f"team {index}")) for index in range(50)]
    team_inserts: list[object] = []

    def record(conn: object, clause_element: object, *arguments: object) -> None:
        if getattr(clause_element, "table", None) is ImTeam.__table__:  # type: ignore[attr-defined]  # __table__ is set by the metaclass
            team_inserts.append(clause_element)

    event.listen(connection, "before_execute", record)

    # --- Act ---
    ImHero.insert_many(connection, objects=heroes)

    # --- Assert ---
    assert len(team_inserts) == 1
    assert _hero_teams(connection) == [(f"hero {index}", f"team {index}") for index in range(50)]


def test_insert_many_cascades_through_nested_targets(connection: Connection) -> None:
    """A new target's own many-to-one target is inserted first, as with ``insert()``."""
    # --- Arrange ---
    league = ImLeague(name="Marvel")
    heroes = [ImHero(name="Thor", team=ImTeam(name="Avengers", league=league))]

    # --- Act ---
    ImHero.insert_many(connection, objects=heroes)

    # --- Assert ---
    teams = ImTeam.load_all(connection)
    assert [(team.name, team.league.name if team.league else None) for team in teams] == [("Avengers", "Marvel")]
    assert _hero_teams(connection) == [("Thor", "Avengers")]


def test_insert_many_routes_polymorphic_targets_to_their_foreign_keys(connection: Connection) -> None:
    """Polymorphic-FK targets are inserted and each object's active foreign key is set."""
    # --- Arrange ---
    items = [
        ImItem(category="A", variant=ImCatalogA(label="alpha")),
        ImItem(category="B", variant=ImCatalogB(label="beta")),
    ]

    # --- Act ---
    ImItem.insert_many(connection, objects=items)

    # --- Assert ---
    stored = ImItem.load_all(connection, order_by=ImItem.c.id)
    assert [(item.category, item.variant.label if item.variant else None) for item in stored] == [
        ("A", "alpha"),
        ("B", "beta"),
    ]
    assert [(item.a_id is None, item.b_id is None) for item in stored] == [(False, True), (True, False)]
