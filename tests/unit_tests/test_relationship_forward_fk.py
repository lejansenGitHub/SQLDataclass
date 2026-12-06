"""Many-to-one FK binding for a target that is a forward reference at class creation.

The target class does not exist yet, so no ``{name}_id`` column is injected and the binding is
resolved on first use. No ``from __future__ import annotations`` here: the other fields must stay
real types while the target annotation is an unresolvable string.
"""

from collections.abc import Iterator

import pytest
from sqlalchemy import Connection, create_engine

from sqldataclass import Field, Relationship, SQLDataclass


class _OneFkHolder(SQLDataclass, table=True):
    __tablename__ = "test_forward_fk_one_fk_holders"
    id: int = Field(primary_key=True)
    target_ref: int | None = Field(default=None, foreign_key="test_forward_fk_targets.id")
    target: "_ForwardTarget" = Relationship()


class _TwoFkHolder(SQLDataclass, table=True):
    __tablename__ = "test_forward_fk_two_fk_holders"
    id: int = Field(primary_key=True)
    created_by_id: int | None = Field(default=None, foreign_key="test_forward_fk_targets.id")
    assigned_to_id: int | None = Field(default=None, foreign_key="test_forward_fk_targets.id")
    assignee: "_ForwardTarget" = Relationship()


class _ForwardTarget(SQLDataclass, table=True):
    __tablename__ = "test_forward_fk_targets"
    id: int | None = Field(default=None, primary_key=True)
    name: str


@pytest.fixture
def connection() -> Iterator[Connection]:
    engine = create_engine("sqlite://")
    for model in (_ForwardTarget, _OneFkHolder, _TwoFkHolder):
        model.__table__.create(engine)
    with engine.begin() as connection:
        yield connection


def test_forward_target_with_one_fk_cascades_into_it(connection: Connection) -> None:
    # --- Act ---
    holder = _OneFkHolder(id=10, target=_ForwardTarget(name="one"))
    holder.insert(connection)

    # --- Assert ---
    assert holder.target.id is not None
    assert holder.target_ref == holder.target.id


def test_forward_target_with_two_fks_raises_on_first_use(connection: Connection) -> None:
    # --- Input ---
    holder = _TwoFkHolder(id=10, assignee=_ForwardTarget(name="assignee"))

    # --- Assert ---
    with pytest.raises(TypeError, match=r"set Relationship\(foreign_key=\.\.\.\) on 'assignee'"):
        holder.insert(connection)
