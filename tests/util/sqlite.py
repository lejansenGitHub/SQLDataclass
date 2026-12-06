"""SQLite helpers for tests."""

from __future__ import annotations

import sqlite3

from sqlalchemy.engine import Connection

LOWEST_SQLITE_PARAMETER_LIMIT = 999
"""Bound parameters per statement in SQLite before 3.32; later builds default to 32,766, Debian's to 250,000."""


def lower_sqlite_parameter_limit(connection: Connection) -> None:
    """Make *connection* reject statements with more than ``LOWEST_SQLITE_PARAMETER_LIMIT`` bound parameters."""
    driver_connection: sqlite3.Connection = connection.connection.driver_connection  # type: ignore[assignment]  # the sqlite3 driver's connection
    driver_connection.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, LOWEST_SQLITE_PARAMETER_LIMIT)
