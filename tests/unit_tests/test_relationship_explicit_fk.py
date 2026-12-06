"""Tests for F1 / #6: Relationship(foreign_key="<local_col>") to bind a relationship to an existing FK column.

When the FK column on the model uses a domain-specific name (e.g. ``account_id``)
that doesn't match the auto-injection convention (``{relationship}_id``), the
caller can declare ``Relationship(foreign_key="account_id")`` to point the
relationship at the existing column. SD then skips the implicit FK injection
and uses the named column as the join source.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from sqlalchemy import Connection, create_engine

from sqldataclass import Field, Relationship, SQLDataclass


class _Account(SQLDataclass, table=True):
    __tablename__ = "test_explicit_fk_accounts"
    id: int = Field(primary_key=True)
    name: str


def test_explicit_fk_skips_auto_injection() -> None:
    """Relationship(foreign_key="<local>") does not auto-inject {name}_id."""

    class Parent(SQLDataclass, table=True):
        __tablename__ = "test_explicit_fk_parents_a"
        id: int = Field(primary_key=True)
        owner_id: int = Field(foreign_key="test_explicit_fk_accounts.id")
        owner: _Account | None = Relationship(foreign_key="owner_id")

    column_names = [col.name for col in Parent.__table__.columns]

    # --- Assert ---
    assert "owner_id" in column_names
    assert "owner_id_id" not in column_names  # naive injection that must NOT happen
    # The relationship-named column ("owner_id" already exists, but check that an
    # *additional* "{name}_id" wasn't invented either):
    assert column_names.count("owner_id") == 1


def test_explicit_fk_relationship_resolves() -> None:
    """The relationship is registered and its target type is the related class."""

    class Parent(SQLDataclass, table=True):
        __tablename__ = "test_explicit_fk_parents_b"
        id: int = Field(primary_key=True)
        owner_id: int = Field(foreign_key="test_explicit_fk_accounts.id")
        owner: _Account | None = Relationship(foreign_key="owner_id")

    # --- Assert ---
    assert "owner" in Parent.__relationships__
    rel = Parent.__relationships__["owner"]
    assert _Account in rel.target_types
    assert rel.kind == "many_to_one"


def test_explicit_fk_missing_local_column_raises() -> None:
    """Naming a non-existent local column raises a clear error at class construction."""
    # --- Assert ---
    with pytest.raises(TypeError, match="foreign_key='nonexistent_col'"):

        class _Bad(SQLDataclass, table=True):  # local class to capture construction error
            __tablename__ = "test_explicit_fk_bad"
            id: int = Field(primary_key=True)
            owner: _Account | None = Relationship(foreign_key="nonexistent_col")


def test_default_auto_injection_still_works_for_other_relationships() -> None:
    """A second relationship on the same model without foreign_key= still gets auto-injected."""

    class Parent(SQLDataclass, table=True):
        __tablename__ = "test_explicit_fk_parents_c"
        id: int = Field(primary_key=True)
        owner_id: int = Field(foreign_key="test_explicit_fk_accounts.id")
        owner: _Account | None = Relationship(foreign_key="owner_id")
        # No foreign_key= here — SD auto-injects backup_account_id.
        backup_account: _Account | None = Relationship()

    column_names = [col.name for col in Parent.__table__.columns]

    # --- Assert ---
    assert "owner_id" in column_names
    assert "backup_account_id" in column_names


def test_explicit_fk_nullable_column_propagates() -> None:
    """The relationship works when the local FK column is nullable."""

    class Parent(SQLDataclass, table=True):
        __tablename__ = "test_explicit_fk_parents_d"
        id: int = Field(primary_key=True)
        owner_id: int | None = Field(
            default=None,
            foreign_key="test_explicit_fk_accounts.id",
        )
        owner: _Account | None = Relationship(foreign_key="owner_id")

    owner_col = next(c for c in Parent.__table__.columns if c.name == "owner_id")

    # --- Assert ---
    assert owner_col.nullable is True
    assert "owner" in Parent.__relationships__


# ---------------------------------------------------------------------------
# The relationship loads, reloads and cascades through its own FK column
# ---------------------------------------------------------------------------


class _Profile(SQLDataclass, table=True):
    """Three FK columns to accounts; ``owner`` is bound to the middle one.

    A first-FK guess picks ``created_by_id``, a last-FK guess ``approved_by_id``.
    """

    __tablename__ = "test_explicit_fk_profiles"
    id: int = Field(primary_key=True)
    created_by_id: int | None = Field(default=None, foreign_key="test_explicit_fk_accounts.id")
    account_id: int | None = Field(default=None, foreign_key="test_explicit_fk_accounts.id")
    approved_by_id: int | None = Field(default=None, foreign_key="test_explicit_fk_accounts.id")
    owner: _Account | None = Relationship(foreign_key="account_id")


class _Membership(SQLDataclass, table=True):
    """Reaches ``_Profile.owner`` through the nested scalar reload."""

    __tablename__ = "test_explicit_fk_memberships"
    id: int = Field(primary_key=True)
    profile: _Profile | None = Relationship()


class _Person(SQLDataclass, table=True):
    __tablename__ = "test_explicit_fk_persons"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class _Employee(_Person, table=True):
    __tablename__ = "test_explicit_fk_employees"
    salary: float = 0.0


@pytest.fixture
def connection() -> Iterator[Connection]:
    engine = create_engine("sqlite://")
    for model in (_Account, _Profile, _Membership):
        model.__table__.create(engine)
    with engine.begin() as connection:
        for account_id, name in ((1, "creator"), (2, "owner"), (3, "approver")):
            _Account(id=account_id, name=name).insert(connection)
        yield connection


def test_explicit_fk_join_loads_through_bound_column(connection: Connection) -> None:
    # --- Input ---
    _Profile(id=10, created_by_id=1, account_id=2, approved_by_id=3).insert(connection)

    # --- Act ---
    profile = _Profile.load_one(connection, where=_Profile.c.id == 10)

    # --- Assert ---
    assert profile is not None
    assert profile.owner is not None
    assert profile.owner.name == "owner"


def test_explicit_fk_nested_reload_uses_bound_column(connection: Connection) -> None:
    # --- Input ---
    _Profile(id=10, created_by_id=1, account_id=2, approved_by_id=3).insert(connection)
    _Membership(id=20, profile_id=10).insert(connection)

    # --- Act ---
    membership = _Membership.load_one(connection, where=_Membership.c.id == 20)

    # --- Assert ---
    assert membership is not None
    assert membership.profile is not None
    assert membership.profile.owner is not None
    assert membership.profile.owner.name == "owner"


def test_explicit_fk_cascade_insert_fills_bound_column(connection: Connection) -> None:
    # --- Input ---
    owner = _Account.load_one(connection, where=_Account.c.id == 2)

    # --- Act ---
    profile = _Profile(id=10, created_by_id=1, approved_by_id=3, owner=owner)
    profile.insert(connection)

    # --- Assert ---
    assert (profile.created_by_id, profile.account_id, profile.approved_by_id) == (1, 2, 3)


def test_jti_child_many_to_one_binds_to_its_implicit_fk_column() -> None:
    """A JTI child gets ``{name}_id`` like a plain table; other FK columns to the target do not compete."""

    class _AdvisedEmployee(_Person, table=True):  # local class: one-off JTI child
        __tablename__ = "test_explicit_fk_advised_employees"
        mentor_id: int | None = Field(default=None, foreign_key="test_explicit_fk_accounts.id")
        sponsor_id: int | None = Field(default=None, foreign_key="test_explicit_fk_accounts.id")
        advisor: _Account | None = Relationship()

    # --- Input ---
    engine = create_engine("sqlite://")
    for table in (_Account.__table__, _Person.__table__, _AdvisedEmployee.__table__):
        table.create(engine)
    with engine.begin() as connection:
        for account_id, name in ((1, "mentor"), (2, "sponsor"), (3, "advisor")):
            _Account(id=account_id, name=name).insert(connection)
        _AdvisedEmployee(name="eve", mentor_id=1, sponsor_id=2, advisor_id=3).insert(connection)

        # --- Act ---
        employee = _AdvisedEmployee.load_one(connection)

    # --- Assert ---
    assert employee is not None
    assert employee.advisor is not None
    assert employee.advisor.name == "advisor"


# ---------------------------------------------------------------------------
# No guessing: a relationship without a usable FK column raises
# ---------------------------------------------------------------------------


def test_implicit_fk_column_without_foreign_key_raises() -> None:
    """A declared ``{name}_id`` without ``foreign_key=`` used to load as a cross join."""
    with pytest.raises(TypeError, match=r"'owner_id' .* no foreign key to table 'test_explicit_fk_accounts'"):

        class _Bad(SQLDataclass, table=True):  # local class to capture construction error
            __tablename__ = "test_explicit_fk_bad_no_fk"
            id: int = Field(primary_key=True)
            owner_id: int | None = None
            owner: _Account | None = Relationship()


def test_explicit_fk_to_jti_parent_table_raises() -> None:
    """An FK to the JTI parent's table is no join condition for the child's table."""
    with pytest.raises(TypeError, match=r"'employee_id' .* no foreign key to table 'test_explicit_fk_employees'"):

        class _Bad(SQLDataclass, table=True):  # local class to capture construction error
            __tablename__ = "test_explicit_fk_bad_jti_parent"
            id: int = Field(primary_key=True)
            employee_id: int | None = Field(default=None, foreign_key="test_explicit_fk_persons.id")
            employee: _Employee | None = Relationship(foreign_key="employee_id")
