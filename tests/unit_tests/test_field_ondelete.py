"""Tests for Field(ondelete=...): the ON DELETE action of a foreign key constraint."""

from __future__ import annotations

from collections.abc import Generator

import pytest
from sqlalchemy import MetaData, create_engine, event, text
from sqlalchemy.engine import Connection

from sqldataclass import Field, SQLDataclass


class OdTeam(SQLDataclass, table=True):
    __tablename__ = "od_teams"
    id: int = Field(primary_key=True)
    name: str = ""


class OdHero(SQLDataclass, table=True):
    __tablename__ = "od_heroes"
    id: int = Field(primary_key=True)
    name: str = ""
    team_id: int = Field(foreign_key="od_teams.id", ondelete="CASCADE")


class OdSidekick(SQLDataclass, table=True):
    __tablename__ = "od_sidekicks"
    id: int = Field(primary_key=True)
    team_id: int | None = Field(default=None, foreign_key=OdTeam.c.id, ondelete="SET NULL")


@pytest.fixture
def connection() -> Generator[Connection]:
    """Yield an in-memory SQLite connection with foreign keys enforced and the three tables created."""
    metadata = MetaData()
    for model in (OdTeam, OdHero, OdSidekick):
        model.__table__.to_metadata(metadata)
    engine = create_engine("sqlite:///:memory:")
    event.listen(engine, "connect", lambda dbapi_connection, _: dbapi_connection.execute("PRAGMA foreign_keys=ON"))
    metadata.create_all(engine)
    with engine.connect() as conn:
        yield conn


def test_ondelete_is_set_on_the_constraint() -> None:
    """The option reaches the ForeignKey, for a string target and for a column object target."""
    # --- Execute ---
    (hero_foreign_key,) = OdHero.__table__.c.team_id.foreign_keys
    (sidekick_foreign_key,) = OdSidekick.__table__.c.team_id.foreign_keys

    # --- Assert ---
    assert hero_foreign_key.ondelete == "CASCADE"
    assert sidekick_foreign_key.ondelete == "SET NULL"


def test_without_ondelete_the_constraint_has_no_action() -> None:
    """A plain foreign key keeps the database default (no ON DELETE clause)."""

    # --- Input ---
    class OdPlainHero(SQLDataclass, table=True):
        __tablename__ = "od_plain_heroes"
        id: int = Field(primary_key=True)
        team_id: int = Field(foreign_key="od_teams.id")

    # --- Execute ---
    (foreign_key,) = OdPlainHero.__table__.c.team_id.foreign_keys

    # --- Assert ---
    assert foreign_key.ondelete is None


def test_database_applies_the_delete_actions(connection: Connection) -> None:
    """Deleting a team removes its heroes (CASCADE) and detaches its sidekicks (SET NULL)."""
    # --- Input ---
    OdTeam(id=1, name="Avengers").insert(connection)
    OdTeam(id=2, name="X-Men").insert(connection)
    OdHero(id=1, name="Thor", team_id=1).insert(connection)
    OdHero(id=2, name="Storm", team_id=2).insert(connection)
    OdSidekick(id=1, team_id=1).insert(connection)

    # --- Execute ---
    OdTeam.delete(connection, where=OdTeam.c.id == 1)

    # --- Assert ---
    assert [hero.name for hero in OdHero.load_all(connection)] == ["Storm"]
    assert OdSidekick.load_all(connection) == [OdSidekick(id=1, team_id=None)]
    assert connection.execute(text("PRAGMA foreign_keys")).scalar() == 1


def test_ondelete_without_foreign_key_raises() -> None:
    """An ON DELETE action needs a constraint to belong to, so the misuse fails at definition time."""
    # --- Execute / Assert ---
    with pytest.raises(ValueError, match="needs foreign_key"):
        Field(ondelete="CASCADE")
