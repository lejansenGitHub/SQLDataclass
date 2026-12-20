"""Write operations — insert and upsert using SQLAlchemy Core."""

from __future__ import annotations

import dataclasses
from functools import cache
from itertools import groupby
from typing import Any, Sequence

import pydantic
from sqlalchemy import Table, insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Connection

from sqldataclass.registry import table


def insert_row(conn: Connection, table_class: type, values: dict[str, Any]) -> None:
    """Insert a single row using Core INSERT."""
    conn.execute(insert(table(table_class)).values(values))


def insert_many(conn: Connection, table_class: type, rows: Sequence[dict[str, Any]]) -> None:
    """Insert multiple rows using Core INSERT, one executemany per run of rows with the same columns.

    An executemany takes its columns from the first row; a row with other columns (e.g. a None server
    default left out) must go into its own statement.
    """
    statement = insert(table(table_class))
    for _, run in groupby(rows, key=dict.keys):
        conn.execute(statement, list(run))


def insert_many_returning(
    conn: Connection,
    table_class: type,
    domain_objects: Sequence[Any],
    rows: Sequence[dict[str, Any]],
) -> None:
    """Insert *rows* like ``insert_many``, then set every value the database returned on the matching domain object.

    ``RETURNING`` with ``sort_by_parameter_order`` pairs each returned row with its input row; it costs about
    2.5x the insert time on PostgreSQL, so callers opt in.
    """
    target_table = table(table_class)
    statement = insert(target_table).returning(target_table, sort_by_parameter_order=True)
    for _, run in groupby(zip(domain_objects, rows, strict=True), key=lambda pair: pair[1].keys()):
        run_objects, run_rows = zip(*run, strict=True)
        result = conn.execute(statement, list(run_rows))
        for domain_object, returned_row in zip(run_objects, result.mappings(), strict=True):
            for column_name, value in returned_row.items():
                if hasattr(domain_object, column_name):
                    object.__setattr__(domain_object, column_name, value)


def upsert_row(
    conn: Connection,
    table_class: type,
    values: dict[str, Any],
    *,
    index_elements: list[str],
) -> None:
    """PostgreSQL ON CONFLICT upsert.

    Updates all non-index columns on conflict, excluding None values for
    columns with server defaults so the database-generated value is preserved.
    """
    target_table = table(table_class)
    server_defaults = _server_defaulted_columns(table_class)
    stmt = pg_insert(target_table).values(values)
    update_columns = {
        key: value
        for key, value in values.items()
        if key not in index_elements and not (value is None and key in server_defaults)
    }
    if update_columns:
        stmt = stmt.on_conflict_do_update(index_elements=index_elements, set_=update_columns)
    else:
        stmt = stmt.on_conflict_do_nothing(index_elements=index_elements)
    conn.execute(stmt)


def upsert_row_returning(
    conn: Connection,
    table_class: type,
    instance: Any,
    values: dict[str, Any],
    *,
    index_elements: list[str],
) -> None:
    """PostgreSQL ON CONFLICT upsert with RETURNING.

    Like upsert_row, but uses RETURNING to populate DB-generated fields on the
    instance in place.
    """
    target_table = table(table_class)
    server_defaults = _server_defaulted_columns(table_class)
    stmt = pg_insert(target_table).values(values)
    update_columns = {
        key: value
        for key, value in values.items()
        if key not in index_elements and not (value is None and key in server_defaults)
    }
    if update_columns:
        stmt = stmt.on_conflict_do_update(index_elements=index_elements, set_=update_columns)
    else:
        stmt = stmt.on_conflict_do_nothing(index_elements=index_elements)
    returning_stmt = stmt.returning(target_table)
    result = conn.execute(returning_stmt)
    row = result.mappings().fetchone()
    if row:
        for key, value in row.items():
            if hasattr(instance, key):
                object.__setattr__(instance, key, value)


def insert_if_absent_returning(
    conn: Connection,
    table_class: type,
    instance: Any,
    values: dict[str, Any],
    *,
    conflict_columns: list[str],
) -> bool:
    """PostgreSQL ``INSERT ... ON CONFLICT DO NOTHING RETURNING *``.

    Returns ``True`` if a row was inserted (and DB-generated columns are
    hydrated onto *instance* in place via RETURNING), ``False`` if the
    conflict suppressed the insert.
    """
    target_table = table(table_class)
    stmt = (
        pg_insert(target_table)
        .values(values)
        .on_conflict_do_nothing(index_elements=conflict_columns)
        .returning(target_table)
    )
    result = conn.execute(stmt)
    row = result.mappings().fetchone()
    if row is None:
        return False
    for key, value in row.items():
        if hasattr(instance, key):
            object.__setattr__(instance, key, value)
    return True


def _server_defaulted_columns(table_class: type) -> frozenset[str]:
    """Return column names that have server defaults or are autoincrement PKs."""
    if not hasattr(table_class, "__table__"):
        return frozenset()
    return _server_defaulted_table_columns(table(table_class))


@cache
def _server_defaulted_table_columns(target_table: Table) -> frozenset[str]:
    """Cached per table: flattening asks once per row."""
    return frozenset(
        col.name
        for col in target_table.columns
        if col.server_default is not None or (col.primary_key and col.autoincrement is not False)
    )


def flatten_for_table(
    domain_object: Any,
    *,
    exclude_keys: frozenset[str] = frozenset(),
    strip_server_defaults: bool = True,
) -> dict[str, Any]:
    """Flatten a pydantic dataclass to a dict suitable for table insertion.

    Strips nested dicts (which belong to other tables), explicitly excluded keys,
    ``server_managed`` columns (always — the DB owns them via trigger/computed),
    and (when strip_server_defaults=True) None values for columns with server
    defaults (SERIAL PKs, DEFAULT NOW(), etc.) so the database generates the value.
    """
    if hasattr(domain_object, "__pydantic_fields__"):
        raw = {field_name: getattr(domain_object, field_name) for field_name in domain_object.__pydantic_fields__}
    elif hasattr(domain_object, "__dataclass_fields__"):
        raw = dataclasses.asdict(domain_object)
    else:
        raise TypeError(f"Expected a dataclass instance, got {type(domain_object)}")

    # Exclude relationship fields, column=False fields, and server-managed columns
    rel_keys: set[str] = set(getattr(type(domain_object), "__relationships__", {}))
    non_column_keys: set[str] = set(getattr(type(domain_object), "__non_column_fields__", ()))
    server_managed: frozenset[str] = getattr(
        type(domain_object),
        "__server_managed_columns__",
        frozenset(),
    )
    server_defaults = _server_defaulted_columns(type(domain_object)) if strip_server_defaults else frozenset()
    # Table columns are always included (even list/dict values for ARRAY/JSON types).
    # Use cached __table_col_names__ if available to avoid rebuilding the set per call.
    table_col_names: set[str] = getattr(type(domain_object), "__table_col_names__", None) or (
        {c.name for c in type(domain_object).__table__.columns}
        if hasattr(type(domain_object), "__table__")
        else set[str]()
    )

    return {
        key: value
        for key, value in raw.items()
        if key not in exclude_keys
        and key not in rel_keys
        and key not in non_column_keys
        and key not in server_managed
        and not (
            key not in table_col_names
            and (
                isinstance(value, dict | list)
                or dataclasses.is_dataclass(value)
                or isinstance(value, pydantic.BaseModel)
            )
        )
        and not (value is None and key in server_defaults)
    }
