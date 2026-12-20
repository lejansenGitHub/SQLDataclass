"""Collections load through the foreign key they mean, compared against the column it references.

Models are defined inside the tests: a model that names its collection foreign key fails at class creation on
releases without that option, and each test should fail on its own.
"""

from typing import Any

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import Connection

from sqldataclass import Field, Relationship, SQLDataclass


def _connection(*models: Any) -> Connection:
    """In-memory SQLite connection with the tables of *models* created."""
    connection = create_engine("sqlite://").connect()
    SQLDataclass.metadata.create_all(connection, tables=[model.__table__ for model in models])
    return connection


# ---------------------------------------------------------------------------
# Self-referential many-to-many (friends)
# ---------------------------------------------------------------------------


def test_self_referential_many_to_many_loads_through_the_named_link_column() -> None:
    """``foreign_key`` names the link column pointing at the parent; the other link column leads to the target."""

    class CfkFriendship(SQLDataclass, table=True):
        __tablename__ = "cfk_friendships"
        person_id: int = Field(primary_key=True, foreign_key="cfk_people.id")
        friend_id: int = Field(primary_key=True, foreign_key="cfk_people.id")

    class CfkPerson(SQLDataclass, table=True):
        __tablename__ = "cfk_people"
        id: int = Field(primary_key=True)
        name: str
        friends: list["CfkPerson"] = Relationship(link_model=CfkFriendship, foreign_key="person_id")
        friend_of: list["CfkPerson"] = Relationship(link_model=CfkFriendship, foreign_key="friend_id")

    # --- Input ---
    connection = _connection(CfkFriendship, CfkPerson)
    for person_id, name in [(1, "ann"), (2, "ben"), (3, "cid")]:
        CfkPerson(id=person_id, name=name).insert(connection)
    CfkFriendship(person_id=1, friend_id=2).insert(connection)
    CfkFriendship(person_id=1, friend_id=3).insert(connection)

    # --- Act ---
    people = CfkPerson.load_all(connection, order_by=CfkPerson.c.id)

    # --- Assert ---
    assert {person.name: sorted(friend.name for friend in person.friends) for person in people} == {
        "ann": ["ben", "cid"],
        "ben": [],
        "cid": [],
    }
    assert {person.name: [other.name for other in person.friend_of] for person in people} == {
        "ann": [],
        "ben": ["ann"],
        "cid": ["ann"],
    }


def test_self_referential_many_to_many_without_foreign_key_raises() -> None:
    """Two link columns reference the parent: loading raises instead of guessing one."""

    class CfkFollow(SQLDataclass, table=True):
        __tablename__ = "cfk_follows"
        follower_id: int = Field(primary_key=True, foreign_key="cfk_users.id")
        followed_id: int = Field(primary_key=True, foreign_key="cfk_users.id")

    class CfkUser(SQLDataclass, table=True):
        __tablename__ = "cfk_users"
        id: int = Field(primary_key=True)
        follows: list["CfkUser"] = Relationship(link_model=CfkFollow)

    # --- Input ---
    connection = _connection(CfkFollow, CfkUser)
    CfkUser(id=1).insert(connection)

    # --- Assert ---
    with pytest.raises(TypeError, match=r"'follows'.*follower_id, followed_id.*Relationship\(foreign_key=\.\.\.\)"):
        CfkUser.load_all(connection)


# ---------------------------------------------------------------------------
# One-to-many where the child has two foreign keys to the parent
# ---------------------------------------------------------------------------


def test_one_to_many_loads_through_the_named_child_column() -> None:
    """Home and away matches each load through their own foreign key on the match."""

    class CfkMatch(SQLDataclass, table=True):
        __tablename__ = "cfk_matches"
        id: int = Field(primary_key=True)
        home_club_id: int = Field(foreign_key="cfk_clubs.id")
        away_club_id: int = Field(foreign_key="cfk_clubs.id")

    class CfkClub(SQLDataclass, table=True):
        __tablename__ = "cfk_clubs"
        id: int = Field(primary_key=True)
        name: str
        home_matches: list[CfkMatch] = Relationship(foreign_key="home_club_id")
        away_matches: list[CfkMatch] = Relationship(foreign_key="away_club_id")

    # --- Input ---
    connection = _connection(CfkMatch, CfkClub)
    CfkClub(id=1, name="A").insert(connection)
    CfkClub(id=2, name="B").insert(connection)
    CfkMatch(id=100, home_club_id=1, away_club_id=2).insert(connection)

    # --- Act ---
    clubs = CfkClub.load_all(connection, order_by=CfkClub.c.id)

    # --- Assert ---
    assert {club.name: [match.id for match in club.home_matches] for club in clubs} == {"A": [100], "B": []}
    assert {club.name: [match.id for match in club.away_matches] for club in clubs} == {"A": [], "B": [100]}


def test_one_to_many_with_two_foreign_keys_and_no_foreign_key_raises() -> None:
    """Two child columns reference the parent: loading raises instead of guessing one."""

    class CfkTransfer(SQLDataclass, table=True):
        __tablename__ = "cfk_transfers"
        id: int = Field(primary_key=True)
        source_account_id: int = Field(foreign_key="cfk_accounts.id")
        target_account_id: int = Field(foreign_key="cfk_accounts.id")

    class CfkAccount(SQLDataclass, table=True):
        __tablename__ = "cfk_accounts"
        id: int = Field(primary_key=True)
        transfers: list[CfkTransfer] = Relationship()

    # --- Input ---
    connection = _connection(CfkTransfer, CfkAccount)
    CfkAccount(id=1).insert(connection)

    # --- Assert ---
    with pytest.raises(TypeError, match=r"'transfers'.*source_account_id, target_account_id"):
        CfkAccount.load_all(connection)


def test_collection_foreign_key_naming_a_column_without_foreign_key_to_the_parent_raises() -> None:
    """A ``foreign_key`` that names no child column referencing the parent is reported, not ignored."""

    class CfkInvoice(SQLDataclass, table=True):
        __tablename__ = "cfk_invoices"
        id: int = Field(primary_key=True)
        customer_id: int = Field(foreign_key="cfk_customers.id")
        amount: int = 0

    class CfkCustomer(SQLDataclass, table=True):
        __tablename__ = "cfk_customers"
        id: int = Field(primary_key=True)
        invoices: list[CfkInvoice] = Relationship(foreign_key="amount")

    # --- Input ---
    connection = _connection(CfkInvoice, CfkCustomer)
    CfkCustomer(id=1).insert(connection)

    # --- Assert ---
    with pytest.raises(TypeError, match=r"foreign_key='amount'.*cfk_invoices\.amount.*cfk_customers"):
        CfkCustomer.load_all(connection)


# ---------------------------------------------------------------------------
# Foreign keys to a unique non-primary-key column
# ---------------------------------------------------------------------------


def test_one_to_many_matches_children_against_the_referenced_column() -> None:
    """Soldiers reference ``squad.code``: they land on the squad with that code, not the squad with that id."""

    class CfkSoldier(SQLDataclass, table=True):
        __tablename__ = "cfk_soldiers"
        id: int = Field(primary_key=True)
        squad_code: int = Field(foreign_key="cfk_squads.code")

    class CfkSquad(SQLDataclass, table=True):
        __tablename__ = "cfk_squads"
        id: int = Field(primary_key=True)
        code: int = Field(unique=True)
        name: str
        soldiers: list[CfkSoldier] = Relationship()

    # --- Input ---
    connection = _connection(CfkSoldier, CfkSquad)
    CfkSquad(id=1, code=200, name="alpha").insert(connection)
    CfkSquad(id=200, code=999, name="omega").insert(connection)
    CfkSoldier(id=1, squad_code=200).insert(connection)

    # --- Act ---
    squads = CfkSquad.load_all(connection, order_by=CfkSquad.c.id)

    # --- Assert ---
    assert {squad.name: [soldier.id for soldier in squad.soldiers] for squad in squads} == {
        "alpha": [1],
        "omega": [],
    }


def test_many_to_many_matches_against_the_referenced_columns() -> None:
    """Both link columns reference ``code`` columns: parent and target are matched by code, not by id."""

    class CfkBadge(SQLDataclass, table=True):
        __tablename__ = "cfk_badges"
        id: int = Field(primary_key=True)
        code: str = Field(unique=True)

    class CfkScoutBadge(SQLDataclass, table=True):
        __tablename__ = "cfk_scout_badges"
        scout_code: int = Field(primary_key=True, foreign_key="cfk_scouts.code")
        badge_code: str = Field(primary_key=True, foreign_key="cfk_badges.code")

    class CfkScout(SQLDataclass, table=True):
        __tablename__ = "cfk_scouts"
        id: int = Field(primary_key=True)
        code: int = Field(unique=True)
        badges: list[CfkBadge] = Relationship(link_model=CfkScoutBadge)

    # --- Input ---
    connection = _connection(CfkBadge, CfkScoutBadge, CfkScout)
    CfkScout(id=1, code=2).insert(connection)
    CfkScout(id=2, code=1).insert(connection)
    CfkBadge(id=10, code="knots").insert(connection)
    CfkBadge(id=20, code="fire").insert(connection)
    CfkScoutBadge(scout_code=2, badge_code="fire").insert(connection)

    # --- Act ---
    scouts = CfkScout.load_all(connection, order_by=CfkScout.c.id)

    # --- Assert ---
    assert {scout.id: [badge.code for badge in scout.badges] for scout in scouts} == {1: ["fire"], 2: []}


def test_nested_many_to_one_reload_matches_against_the_referenced_column() -> None:
    """``order.platoon.squad`` is reloaded by ``squad.code``, the column the platoon's foreign key references."""

    class CfkReloadSquad(SQLDataclass, table=True):
        __tablename__ = "cfk_reload_squads"
        id: int = Field(primary_key=True)
        code: int = Field(unique=True)
        name: str

    class CfkPlatoon(SQLDataclass, table=True):
        __tablename__ = "cfk_platoons"
        id: int = Field(primary_key=True)
        squad_code: int = Field(foreign_key="cfk_reload_squads.code")
        squad: CfkReloadSquad | None = Relationship(foreign_key="squad_code")

    class CfkOrder(SQLDataclass, table=True):
        __tablename__ = "cfk_orders"
        id: int = Field(primary_key=True)
        platoon: CfkPlatoon | None = Relationship()

    # --- Input ---
    connection = _connection(CfkReloadSquad, CfkPlatoon, CfkOrder)
    CfkReloadSquad(id=1, code=200, name="alpha").insert(connection)
    CfkReloadSquad(id=200, code=999, name="omega").insert(connection)
    CfkPlatoon(id=1, squad_code=200).insert(connection)
    CfkOrder(id=1, platoon_id=1).insert(connection)

    # --- Act ---
    order = CfkOrder.load_one(connection, where=CfkOrder.c.id == 1)

    # --- Assert ---
    assert order is not None
    assert order.platoon is not None
    assert order.platoon.squad is not None
    assert order.platoon.squad.name == "alpha"
