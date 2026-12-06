"""Tests that model instances are fully slotted."""

from __future__ import annotations

import pytest
from sqlalchemy import create_engine

from sqldataclass import Field, SQLDataclass


class SlotTable(SQLDataclass, table=True):
    __tablename__ = "slot_table"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class SlotData(SQLDataclass):
    name: str = ""


def _assert_fully_slotted(model: type) -> None:
    """Every class in the hierarchy except object declares slots, so instances get no dict or weakref."""
    instance = model(name="a")
    slots_in_hierarchy = [getattr(cls, "__slots__", None) for cls in model.__mro__ if cls is not object]
    assert not hasattr(instance, "__dict__")
    assert not hasattr(instance, "__weakref__")
    assert all(slots is not None for slots in slots_in_hierarchy)


def test_table_model_instances_have_no_dict_or_weakref() -> None:
    """The base class declares empty slots, so the generated dataclass slots are the whole layout."""
    _assert_fully_slotted(SlotTable)


def test_data_model_instances_have_no_dict_or_weakref() -> None:
    """Data-only models share the base class and therefore the same layout."""
    _assert_fully_slotted(SlotData)


def test_table_model_rejects_undeclared_attribute() -> None:
    """A stray attribute has nowhere to live, so assignment fails instead of hiding in a dict."""
    # --- Input ---
    instance = SlotTable(name="a")

    # --- Execute / Assert ---
    with pytest.raises(AttributeError):
        instance.other = 1


def test_data_model_rejects_undeclared_attribute() -> None:
    """Same guarantee for data-only models."""
    # --- Input ---
    instance = SlotData(name="a")

    # --- Execute / Assert ---
    with pytest.raises(AttributeError):
        instance.other = 1


class SlotLineType(SQLDataclass, table=True):
    """A field named like the class-level column shortcut ``c`` (IGP's ``line_types`` table has one)."""

    __tablename__ = "slot_line_type"
    id: int | None = Field(default=None, primary_key=True)
    c: float = 0.0


class SlotAttachedNames(SQLDataclass, table=True):
    """One field per class attribute the metaclass attaches after the slotted class exists."""

    __tablename__ = "slot_attached_names"
    id: int | None = Field(default=None, primary_key=True)
    metadata: int = 0
    select: int = 0
    load_all: int = 0
    load_one: int = 0
    insert_many: int = 0
    update: int = 0
    delete: int = 0
    insert: int = 0
    upsert: int = 0
    insert_if_absent: int = 0
    to_dict: int = 0


class SlotLineBase(SQLDataclass, table=True):
    __tablename__ = "slot_line_base"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class SlotCableType(SlotLineBase, table=True):
    """Joined-table child, whose ``c`` merges the child and parent columns."""

    __tablename__ = "slot_cable_type"
    c: float = 0.0


def test_field_named_c_round_trips_and_keeps_the_column_shortcut() -> None:
    """The field ``c`` lives on instances while ``Model.c`` stays the column collection for queries."""
    # --- Input ---
    engine = create_engine("sqlite:///:memory:")
    SQLDataclass.metadata.create_all(engine, tables=[SlotLineType.__table__])
    line_types = [SlotLineType(id=1, c=0.25), SlotLineType(id=2, c=0.5)]

    # --- Execute ---
    with engine.connect() as conn:
        SlotLineType.insert_many(conn, line_types)
        loaded = SlotLineType.load_all(conn, where=SlotLineType.c.c > 0.3)
    engine.dispose()

    # --- Assert ---
    assert loaded == [SlotLineType(id=2, c=0.5)]
    assert loaded[0].c == 0.5
    assert loaded[0].dump() == {"id": 2, "c": 0.5}
    assert SlotLineType.load({"id": 3, "c": 1.0}).c == 1.0


def test_fields_named_like_attached_class_attributes_keep_both_meanings() -> None:
    """Instances read and write their field; the class keeps the attached metadata and query methods."""
    # --- Input ---
    engine = create_engine("sqlite:///:memory:")
    SQLDataclass.metadata.create_all(engine, tables=[SlotAttachedNames.__table__])
    row = SlotAttachedNames(id=1, metadata=1, select=2, update=3, to_dict=4)
    row.delete = 5

    # --- Execute ---
    with engine.connect() as conn:
        SlotAttachedNames.insert_many(conn, [row])
        updated_count = SlotAttachedNames.update({"insert": 6}, conn)
        loaded = SlotAttachedNames.load_one(conn)
    engine.dispose()

    # --- Assert ---
    assert (row.metadata, row.select, row.update, row.to_dict, row.delete) == (1, 2, 3, 4, 5)
    assert updated_count == 1
    assert loaded == SlotAttachedNames(id=1, metadata=1, select=2, update=3, to_dict=4, delete=5, insert=6)
    assert SlotAttachedNames.metadata is SQLDataclass.metadata
    assert "slot_attached_names" in str(SlotAttachedNames.select())


def test_joined_table_child_field_named_c_keeps_the_merged_columns() -> None:
    """A joined-table child stores its field ``c``; ``Model.c`` still resolves child and parent columns."""
    # --- Execute ---
    cable_type = SlotCableType(id=1, name="cable", c=0.75)

    # --- Assert ---
    assert cable_type.c == 0.75
    assert SlotCableType.c.c.table.name == "slot_cable_type"
    assert SlotCableType.c.name.table.name == "slot_line_base"
