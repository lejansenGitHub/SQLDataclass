"""Unit tests for scalar relationships of a joined-table child, joined into its load query; SQLite."""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Literal

from sqlalchemy import create_engine
from sqlalchemy.engine import Connection

from sqldataclass import Field, JoinType, Relationship, SQLDataclass


class JjCardPayment(SQLDataclass, table=True):
    __tablename__ = "jj_card_payments"
    id: int = Field(primary_key=True, foreign_key="jj_persons.id")
    method: Literal["card"] = "card"
    last_four: str = ""


class JjBankPayment(SQLDataclass, table=True):
    __tablename__ = "jj_bank_payments"
    id: int = Field(primary_key=True, foreign_key="jj_persons.id")
    method: Literal["bank"] = "bank"
    iban: str = ""


class JjCatalogA(SQLDataclass, table=True):
    __tablename__ = "jj_catalog_a"
    id: int | None = Field(default=None, primary_key=True)
    label: str = ""


class JjCatalogB(SQLDataclass, table=True):
    __tablename__ = "jj_catalog_b"
    id: int | None = Field(default=None, primary_key=True)
    label: str = ""


class JjDesk(SQLDataclass, table=True):
    __tablename__ = "jj_desks"
    id: int | None = Field(default=None, primary_key=True)
    room: str = ""


class JjPerson(SQLDataclass, table=True):
    """Joined-table root with a discriminated relationship (the payment table's key references the person)."""

    __tablename__ = "jj_persons"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    method: str = "card"
    payment: JjCardPayment | JjBankPayment | None = Relationship(discriminator="method")


class JjEmployee(JjPerson, table=True):
    """Inherits the discriminated relationship; declares a polymorphic-FK one and an inner many-to-one."""

    __tablename__ = "jj_employees"
    category: str = "A"
    a_id: int | None = Field(default=None, foreign_key="jj_catalog_a.id")
    b_id: int | None = Field(default=None, foreign_key="jj_catalog_b.id")
    item: JjCatalogA | JjCatalogB | None = Relationship(
        discriminator="category",
        polymorphic_fks={"A": ("a_id", JjCatalogA), "B": ("b_id", JjCatalogB)},
    )
    desk_id: int | None = Field(default=None, foreign_key="jj_desks.id")
    desk: JjDesk | None = Relationship(join_type=JoinType.INNER)


class JjMemberBase(SQLDataclass, table=True):
    __tablename__ = "jj_member_bases"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class JjMember(JjMemberBase, table=True):
    """Its many-to-one targets its own parent table, which the load query already joins."""

    __tablename__ = "jj_members"
    mentor_id: int | None = Field(default=None, foreign_key="jj_member_bases.id")
    mentor: JjMemberBase | None = Relationship()


@contextmanager
def _connection() -> Iterator[Connection]:
    """Connection to a fresh in-memory database.

    Desk 1; catalog B entry 1; employee 1 "ada" paying by card, with catalog B entry 1 and desk 1; employee 2
    "bob" paying by bank, without a desk; member base 1 "mia" and member 2 "max" mentored by her.
    """
    engine = create_engine("sqlite:///:memory:")
    tables = [
        JjCardPayment.__table__,
        JjBankPayment.__table__,
        JjCatalogA.__table__,
        JjCatalogB.__table__,
        JjDesk.__table__,
        JjPerson.__table__,
        JjEmployee.__table__,
        JjMemberBase.__table__,
        JjMember.__table__,
    ]
    SQLDataclass.metadata.create_all(engine, tables=tables)
    try:
        with engine.connect() as conn:
            JjDesk(room="r1").insert(conn)
            JjCatalogB(label="b").insert(conn)
            JjEmployee(name="ada", payment=None, category="B", b_id=1, desk_id=1).insert(conn)
            JjEmployee(name="bob", method="bank", payment=None).insert(conn)
            JjCardPayment(id=1, last_four="4242").insert(conn)
            JjBankPayment(id=2, iban="DE00").insert(conn)
            JjMemberBase(name="mia").insert(conn)
            JjMember(name="max", mentor_id=1).insert(conn)
            yield conn
    finally:
        engine.dispose()


def test_inherited_discriminated_relationship_loads_on_child() -> None:
    """The parent's discriminated ``payment`` loads on the child, joined from the parent table."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        ada = JjEmployee.load_one(conn, where=JjEmployee.c.name == "ada")

    # --- Assert ---
    assert ada is not None
    assert ada.payment == JjCardPayment(id=1, last_four="4242")


def test_own_polymorphic_fk_relationship_loads_on_child() -> None:
    """The child's polymorphic-FK ``item`` loads through its own table's ``b_id``."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        ada = JjEmployee.load_one(conn, where=JjEmployee.c.name == "ada")

    # --- Assert ---
    assert ada is not None
    assert ada.item == JjCatalogB(id=1, label="b")


def test_inner_many_to_one_on_child_filters_rows_like_on_a_plain_table() -> None:
    """``join_type=INNER`` drops the employee without a desk; the other one keeps all its scalar relationships."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        employees = JjEmployee.load_all(conn)

    # --- Assert ---
    assert [employee.name for employee in employees] == ["ada"]
    assert employees[0].desk == JjDesk(id=1, room="r1")
    assert employees[0].payment == JjCardPayment(id=1, last_four="4242")


def test_skipped_inner_many_to_one_on_child_keeps_every_row() -> None:
    """Without ``desk`` in ``relationships=``, no inner join filters; bob's bank payment loads too."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        employees = JjEmployee.load_all(conn, order_by=JjEmployee.c.id, relationships={"payment"})

    # --- Assert ---
    assert [employee.payment for employee in employees] == [
        JjCardPayment(id=1, last_four="4242"),
        JjBankPayment(id=2, iban="DE00"),
    ]


def test_many_to_one_to_an_ancestor_table_joins_through_an_alias() -> None:
    """``mentor`` targets the member's own parent table: it joins as an alias, the row's own name stays."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        members = JjMember.load_all(conn)

    # --- Assert ---
    assert [(member.name, member.mentor) for member in members] == [("max", JjMemberBase(id=1, name="mia"))]
