"""Query execution — the core of the memory-light approach.

Prefer `load_all` over `fetch_all` + manual loop: `load_all` converts rows to
domain objects inline during cursor iteration, avoiding the intermediate
`list[dict]` memory spike.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any, TypeVar

from sqlalchemy import select
from sqlalchemy.engine import Connection, Result
from sqlalchemy.sql import Executable

from sqldataclass.loading import build_all

_T = TypeVar("_T")


def row_dicts(result: Result[Any]) -> Iterator[dict[str, Any]]:
    """Yield each row of ``result`` as a plain dict.

    Zips the column keys with the row tuple instead of going through
    ``result.mappings()``, whose per-row mapping view costs about as much
    as the pydantic validation that follows.
    """
    keys = tuple(result.keys())
    for row in result:
        yield dict(zip(keys, row, strict=True))


def load_all(conn: Connection, query: Executable, cls: type[_T]) -> list[_T]:
    """Execute query and construct domain objects directly — no intermediate list[dict].

    Rows are fetched and turned into objects chunk by chunk (see ``loading``),
    avoiding the memory spike of materializing all rows as dicts first.
    """
    return build_all(cls, conn.execute(query))


def fetch_all(conn: Connection, query: Executable) -> list[dict[str, object]]:
    """Execute query and return list of plain dicts."""
    return list(row_dicts(conn.execute(query)))


def fetch_one(conn: Connection, query: Executable) -> dict[str, object] | None:
    """Execute query and return a single plain dict, or None."""
    row = conn.execute(query).mappings().one_or_none()
    if row is None:
        return None
    return dict(row)


def select_columns(*table_classes: type) -> Executable:
    """Build a select() with all columns from the given ORM-mapped classes."""
    columns = []
    for cls in table_classes:
        columns.extend(cls.__table__.columns)  # type: ignore[attr-defined]  # SA table attrs set dynamically by metaclass
    return select(*columns)
