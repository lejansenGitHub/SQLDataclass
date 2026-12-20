"""Two many-to-one relationships to the same table each load and insert through their own foreign key."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from sqlalchemy import Connection, create_engine, insert

from sqldataclass import Field, Relationship, SQLDataclass


class SameTargetLeague(SQLDataclass, table=True):
    __tablename__ = "same_target_leagues"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class SameTargetClub(SQLDataclass, table=True):
    __tablename__ = "same_target_clubs"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    league: SameTargetLeague | None = Relationship()
    former_league_id: int | None = Field(default=None, foreign_key="same_target_leagues.id")
    former_league: SameTargetLeague | None = Relationship(foreign_key="former_league_id")


class SameTargetPlayer(SQLDataclass, table=True):
    __tablename__ = "same_target_players"
    id: int | None = Field(default=None, primary_key=True)
    club: SameTargetClub | None = Relationship()


class SameTargetAmbiguousHero(SQLDataclass, table=True):
    """Defined before its target, so no ``team_id`` is injected and two FKs remain."""

    __tablename__ = "same_target_ambiguous_heroes"
    id: int | None = Field(default=None, primary_key=True)
    home_team_reference: int | None = Field(default=None, foreign_key="same_target_ambiguous_teams.id")
    away_team_reference: int | None = Field(default=None, foreign_key="same_target_ambiguous_teams.id")
    team: SameTargetAmbiguousTeam | None = Relationship()


class SameTargetAmbiguousTeam(SQLDataclass, table=True):
    __tablename__ = "same_target_ambiguous_teams"
    id: int | None = Field(default=None, primary_key=True)


@pytest.fixture
def conn() -> Iterator[Connection]:
    engine = create_engine("sqlite:///:memory:")
    SQLDataclass.metadata.create_all(
        engine,
        tables=[
            SameTargetLeague.__table__,
            SameTargetClub.__table__,
            SameTargetPlayer.__table__,
            SameTargetAmbiguousTeam.__table__,
            SameTargetAmbiguousHero.__table__,
        ],
    )
    with engine.connect() as connection:
        connection.execute(
            insert(SameTargetLeague.__table__), [{"id": 1, "name": "first"}, {"id": 2, "name": "second"}]
        )
        connection.execute(
            insert(SameTargetClub.__table__),
            [
                {"id": 1, "name": "a", "league_id": 1, "former_league_id": 2},
                {"id": 2, "name": "b", "league_id": 2, "former_league_id": 1},
            ],
        )
        connection.execute(insert(SameTargetPlayer.__table__), [{"id": 1, "club_id": 1}, {"id": 2, "club_id": 2}])
        yield connection
    engine.dispose()


def test_load_all_loads_each_relationship_through_its_own_foreign_key(conn: Connection) -> None:
    # --- Act ---
    clubs = SameTargetClub.load_all(conn, order_by=SameTargetClub.c.id)

    # --- Assert ---
    assert [(club.league, club.former_league) for club in clubs] == [
        (SameTargetLeague(id=1, name="first"), SameTargetLeague(id=2, name="second")),
        (SameTargetLeague(id=2, name="second"), SameTargetLeague(id=1, name="first")),
    ]


def test_load_one_loads_each_relationship_through_its_own_foreign_key(conn: Connection) -> None:
    # --- Act ---
    club = SameTargetClub.load_one(conn, where=SameTargetClub.c.id == 1)

    # --- Assert ---
    assert club is not None
    assert club.league == SameTargetLeague(id=1, name="first")
    assert club.former_league == SameTargetLeague(id=2, name="second")


def test_nested_chain_loads_each_relationship_through_its_own_foreign_key(conn: Connection) -> None:
    # --- Act ---
    players = SameTargetPlayer.load_all(conn, order_by=SameTargetPlayer.c.id)

    # --- Assert ---
    clubs = [player.club for player in players]
    assert all(club is not None for club in clubs)
    assert [(club.league, club.former_league) for club in clubs if club is not None] == [
        (SameTargetLeague(id=1, name="first"), SameTargetLeague(id=2, name="second")),
        (SameTargetLeague(id=2, name="second"), SameTargetLeague(id=1, name="first")),
    ]


def test_unnamed_relationship_with_two_foreign_keys_and_no_id_column_raises(conn: Connection) -> None:
    # --- Arrange ---
    conn.execute(insert(SameTargetAmbiguousTeam.__table__), [{"id": 1}, {"id": 2}])
    conn.execute(
        insert(SameTargetAmbiguousHero.__table__), [{"id": 1, "home_team_reference": 1, "away_team_reference": 2}]
    )

    # --- Act / Assert ---
    with pytest.raises(TypeError, match="cannot choose between the foreign keys home_team_reference"):
        SameTargetAmbiguousHero.load_all(conn)


def test_insert_stores_each_relationship_in_its_own_foreign_key(conn: Connection) -> None:
    # --- Arrange ---
    club = SameTargetClub(
        name="c", league=SameTargetLeague(name="third"), former_league=SameTargetLeague(name="fourth")
    )

    # --- Act ---
    club.insert(conn)

    # --- Assert ---
    stored = SameTargetClub.load_one(conn, where=SameTargetClub.c.name == "c")
    assert stored is not None
    assert (stored.league, stored.former_league) == (
        SameTargetLeague(id=3, name="third"),
        SameTargetLeague(id=4, name="fourth"),
    )


def test_insert_many_stores_each_relationship_in_its_own_foreign_key(conn: Connection) -> None:
    # --- Arrange ---
    first = SameTargetLeague.load_one(conn, where=SameTargetLeague.c.id == 1)
    clubs = [
        SameTargetClub(name="c", league=first, former_league=SameTargetLeague(name="third")),
        SameTargetClub(name="d", league=SameTargetLeague(name="fourth"), former_league=first),
    ]

    # --- Act ---
    SameTargetClub.insert_many(conn, objects=clubs)

    # --- Assert ---
    stored = SameTargetClub.load_all(conn, where=SameTargetClub.c.name.in_(["c", "d"]), order_by=SameTargetClub.c.id)
    assert [
        (club.league.name, club.former_league.name)
        for club in stored
        if club.league is not None and club.former_league is not None
    ] == [("first", "third"), ("fourth", "first")]
