"""Tests for ``Model.insert_many(..., returning=True)``: generated values written back onto the instances."""

from __future__ import annotations

from collections.abc import Generator

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import Connection

from sqldataclass import Field, SQLDataclass, SQLModel


class ImrTicket(SQLDataclass, table=True):
    __tablename__ = "imr_tickets"
    id: int | None = Field(default=None, primary_key=True)
    title: str
    status: str | None = Field(default=None, server_default="open")


class ImrNote(SQLModel, table=True):
    __tablename__ = "imr_notes"
    id: int | None = Field(default=None, primary_key=True)
    text: str = ""


@pytest.fixture
def connection() -> Generator[Connection]:
    """Yield a connection to an in-memory SQLite database with the test tables."""
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        for model in (ImrTicket, ImrNote):
            model.__table__.create(connection)  # type: ignore[attr-defined]  # __table__ is set by the metaclass
        yield connection


def test_insert_many_leaves_generated_values_unset_by_default(connection: Connection) -> None:
    """Without ``returning`` the fast path writes nothing back."""
    # --- Arrange ---
    tickets = [ImrTicket(title="a"), ImrTicket(title="b")]

    # --- Act ---
    ImrTicket.insert_many(connection, objects=tickets)

    # --- Assert ---
    assert [(ticket.id, ticket.status) for ticket in tickets] == [(None, None), (None, None)]


def test_insert_many_returning_sets_keys_and_server_defaults_in_input_order(connection: Connection) -> None:
    """Every instance gets its own row's key and server defaults, also across runs of different columns."""
    # --- Arrange ---
    tickets = [
        ImrTicket(title="a"),
        ImrTicket(title="b", status="closed"),
        ImrTicket(title="c"),
        ImrTicket(title="d"),
    ]

    # --- Act ---
    ImrTicket.insert_many(connection, objects=tickets, returning=True)

    # --- Assert ---
    stored = {ticket.title: ticket for ticket in ImrTicket.load_all(connection)}
    assert [(ticket.id, ticket.status) for ticket in tickets] == [
        (stored[title].id, stored[title].status) for title in ("a", "b", "c", "d")
    ]
    assert [ticket.status for ticket in tickets] == ["open", "closed", "open", "open"]


def test_insert_many_returning_on_sqlmodel(connection: Connection) -> None:
    """The SQLModel variant writes keys back the same way."""
    # --- Arrange ---
    notes = [ImrNote(text="x"), ImrNote(text="y")]

    # --- Act ---
    ImrNote.insert_many(connection, objects=notes, returning=True)

    # --- Assert ---
    assert [note.id for note in notes] == [note.id for note in ImrNote.load_all(connection, order_by=ImrNote.c.id)]
    assert None not in [note.id for note in notes]
