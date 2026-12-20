"""Tests for ``instance.update_row()`` and ``instance.delete_row()`` (row addressed by primary key)."""

from __future__ import annotations

from collections.abc import Generator

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import Connection

from sqldataclass import Field, SQLDataclass, SQLModel


class UrHero(SQLDataclass, table=True):
    __tablename__ = "ur_heroes"
    id: int | None = Field(default=None, primary_key=True)
    name: str
    age: int | None = None


class UrStamped(SQLDataclass, table=True):
    __tablename__ = "ur_stamped"
    id: int | None = Field(default=None, primary_key=True)
    name: str
    content_hash: int = Field(default=0, server_managed=True, server_default="0")


class UrAnimal(SQLDataclass, table=True):
    __tablename__ = "ur_animals"
    id: int | None = Field(default=None, primary_key=True)
    species: str = ""
    attributes: dict[str, int] = Field(default_factory=dict)


class UrDog(UrAnimal, table=True):
    __tablename__ = "ur_dogs"
    breed: str = ""


class UrPlayer(SQLModel, table=True):
    __tablename__ = "ur_players"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    score: int = 0


class UrPost(SQLDataclass, table=True):
    __tablename__ = "ur_posts"
    __default_where__ = lambda: UrPost.c.deprecated.is_(False)  # noqa: E731  # lambda needed for forward-reference
    id: int | None = Field(default=None, primary_key=True)
    title: str
    deprecated: bool = False


class UrLogLine(SQLDataclass, table=True):
    __tablename__ = "ur_log_lines"
    message: str


@pytest.fixture
def connection() -> Generator[Connection]:
    """Yield a connection to an in-memory SQLite database with the test tables."""
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        for model in (UrHero, UrStamped, UrAnimal, UrDog, UrPlayer, UrPost, UrLogLine):
            model.__table__.create(connection)  # type: ignore[attr-defined]  # __table__ is set by the metaclass
        yield connection


def test_update_row_writes_every_column_of_its_row(connection: Connection) -> None:
    """All non-key columns of the instance are written to its row; other rows stay."""
    # --- Arrange ---
    hero = UrHero(name="Spider-Man", age=25)
    hero.insert(connection)
    other = UrHero(name="Iron Man", age=40)
    other.insert(connection)
    hero.name = "Peter Parker"
    hero.age = 26

    # --- Act ---
    updated = hero.update_row(connection)

    # --- Assert ---
    assert updated is True
    assert UrHero.load_all(connection, order_by=UrHero.c.id) == [
        UrHero(id=hero.id, name="Peter Parker", age=26),
        UrHero(id=other.id, name="Iron Man", age=40),
    ]


def test_update_row_with_fields_writes_only_those_columns(connection: Connection) -> None:
    """``fields=`` limits the update; other changed attributes are not written."""
    # --- Arrange ---
    hero = UrHero(name="Spider-Man", age=25)
    hero.insert(connection)
    hero.name = "Peter Parker"
    hero.age = 26

    # --- Act ---
    hero.update_row(connection, fields=["age"])

    # --- Assert ---
    assert UrHero.load_one(connection, where=UrHero.c.id == hero.id) == UrHero(id=hero.id, name="Spider-Man", age=26)


def test_update_row_returns_false_when_the_row_is_missing(connection: Connection) -> None:
    """An instance whose primary key matches no row updates nothing."""
    # --- Arrange ---
    hero = UrHero(id=99, name="Nobody")

    # --- Act ---
    updated = hero.update_row(connection)

    # --- Assert ---
    assert updated is False
    assert UrHero.load_all(connection) == []


def test_update_row_without_primary_key_value_raises(connection: Connection) -> None:
    """An instance that was never inserted has no row to address."""
    # --- Arrange ---
    hero = UrHero(name="Spider-Man")

    # --- Assert ---
    with pytest.raises(ValueError, match="no primary key value"):
        hero.update_row(connection)


def test_update_row_on_model_without_primary_key_raises(connection: Connection) -> None:
    """A table without a primary key cannot address a single row."""
    # --- Arrange ---
    line = UrLogLine(message="started")

    # --- Assert ---
    with pytest.raises(ValueError, match="has no primary key"):
        line.update_row(connection)


def test_update_row_refuses_primary_key(connection: Connection) -> None:
    """The primary key addresses the row and is never written."""
    # --- Arrange ---
    stamped = UrStamped(name="a")
    stamped.insert(connection)

    # --- Assert ---
    with pytest.raises(ValueError, match=r"cannot write \['id'\]"):
        stamped.update_row(connection, fields=["id"])


def test_update_row_refuses_unknown_field(connection: Connection) -> None:
    """A name that is no column of the model is rejected."""
    # --- Arrange ---
    stamped = UrStamped(name="a")
    stamped.insert(connection)

    # --- Assert ---
    with pytest.raises(ValueError, match=r"cannot write \['unknown'\]"):
        stamped.update_row(connection, fields=["unknown"])


def test_update_row_refuses_server_managed_field(connection: Connection) -> None:
    """A ``server_managed`` column belongs to the database."""
    # --- Arrange ---
    stamped = UrStamped(name="a")
    stamped.insert(connection)

    # --- Assert ---
    with pytest.raises(ValueError, match=r"cannot write \['content_hash'\]"):
        stamped.update_row(connection, fields=["content_hash"])


def test_update_row_leaves_server_managed_columns_to_the_database(connection: Connection) -> None:
    """A ``server_managed`` column keeps its database value although the instance differs."""
    # --- Arrange ---
    stamped = UrStamped(name="a")
    stamped.insert(connection)
    stamped.name = "b"
    stamped.content_hash = 42

    # --- Act ---
    stamped.update_row(connection)

    # --- Assert ---
    assert UrStamped.load_one(connection, where=UrStamped.c.id == stamped.id) == UrStamped(
        id=stamped.id, name="b", content_hash=0
    )


def test_update_row_on_joined_table_child_writes_parent_and_child_columns(connection: Connection) -> None:
    """A JTI child routes its columns, JSON ones included, to the parent and the child table."""
    # --- Arrange ---
    dog = UrDog(species="canine", breed="Collie")
    dog.insert(connection)
    other = UrDog(species="canine", breed="Pug")
    other.insert(connection)
    dog.species = "wolf"
    dog.attributes = {"age": 3}
    dog.breed = "Husky"

    # --- Act ---
    updated = dog.update_row(connection)

    # --- Assert ---
    assert updated is True
    assert UrDog.load_all(connection, order_by=UrDog.c.id) == [
        UrDog(id=dog.id, species="wolf", attributes={"age": 3}, breed="Husky"),
        UrDog(id=other.id, species="canine", breed="Pug"),
    ]


def test_update_row_skips_rows_hidden_by_default_where(connection: Connection) -> None:
    """A row outside ``__default_where__`` is not updated, like with ``Model.update``."""
    # --- Arrange ---
    post = UrPost(title="old", deprecated=True)
    post.insert(connection)
    post.title = "new"

    # --- Act ---
    updated = post.update_row(connection)

    # --- Assert ---
    assert updated is False
    assert UrPost.load_all(connection, apply_default_where=False) == [UrPost(id=post.id, title="old", deprecated=True)]


def test_update_row_on_sqlmodel(connection: Connection) -> None:
    """The SQLModel variant has the same method."""
    # --- Arrange ---
    player = UrPlayer(name="Ada", score=1)
    player.insert(connection)
    player.score = 2

    # --- Act ---
    updated = player.update_row(connection)

    # --- Assert ---
    assert updated is True
    assert UrPlayer.load_one(connection, where=UrPlayer.c.id == player.id) == UrPlayer(
        id=player.id, name="Ada", score=2
    )


def test_delete_row_deletes_only_its_row(connection: Connection) -> None:
    """The row with the instance's primary key is deleted; other rows stay."""
    # --- Arrange ---
    hero = UrHero(name="Spider-Man")
    hero.insert(connection)
    other = UrHero(name="Iron Man")
    other.insert(connection)

    # --- Act ---
    deleted = hero.delete_row(connection)

    # --- Assert ---
    assert deleted is True
    assert UrHero.load_all(connection) == [other]


def test_delete_row_returns_false_when_the_row_is_missing(connection: Connection) -> None:
    """Deleting an instance whose primary key matches no row deletes nothing."""
    # --- Arrange ---
    hero = UrHero(id=99, name="Nobody")

    # --- Act ---
    deleted = hero.delete_row(connection)

    # --- Assert ---
    assert deleted is False


def test_delete_row_without_primary_key_value_raises(connection: Connection) -> None:
    """An instance that was never inserted has no row to delete."""
    # --- Arrange ---
    hero = UrHero(name="Spider-Man")

    # --- Assert ---
    with pytest.raises(ValueError, match="no primary key value"):
        hero.delete_row(connection)


def test_delete_row_on_joined_table_child_deletes_parent_and_child_rows(connection: Connection) -> None:
    """A JTI child deletes its child row and its parent row."""
    # --- Arrange ---
    dog = UrDog(species="canine", breed="Collie")
    dog.insert(connection)
    other = UrDog(species="canine", breed="Pug")
    other.insert(connection)

    # --- Act ---
    deleted = dog.delete_row(connection)

    # --- Assert ---
    assert deleted is True
    assert UrDog.load_all(connection) == [other]
    assert UrAnimal.load_all(connection) == [UrAnimal(id=other.id, species="canine")]


def test_delete_row_on_sqlmodel(connection: Connection) -> None:
    """The SQLModel variant has the same method."""
    # --- Arrange ---
    player = UrPlayer(name="Ada")
    player.insert(connection)

    # --- Act ---
    deleted = player.delete_row(connection)

    # --- Assert ---
    assert deleted is True
    assert UrPlayer.load_all(connection) == []
