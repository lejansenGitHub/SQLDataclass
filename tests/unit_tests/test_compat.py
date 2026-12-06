"""Tests for sqldataclass.compat — from_psycopg bridge.

Covers:
- psycopg (v3) dispatch.
- psycopg2 dispatch (B6).
- ImportError when neither driver is available.
- TypeError for unrelated objects.
- B7: from_psycopg picks the driver URL and restores do_rollback.
- The caller's transaction survives wrapping, closing and garbage collection
  of the wrapper; an explicit rollback() still rolls back.
"""

from __future__ import annotations

import gc
import sqlite3
import sys
from collections.abc import Iterator
from types import ModuleType

import pytest
from pytest_mock import MockerFixture
from sqlalchemy import create_engine

from sqldataclass.compat import (
    _detect_driver_and_extract_connection,
    _extract_connection,
    from_psycopg,
)

# ---------------------------------------------------------------------------
# Fake psycopg (v3) and psycopg2 modules registered in sys.modules so
# isinstance checks succeed without the real packages.
# ---------------------------------------------------------------------------


class _FakePsycopg3Connection:
    pass


class _FakePsycopg3Cursor:
    def __init__(self, connection: _FakePsycopg3Connection) -> None:
        self.connection = connection


class _FakePsycopg2Connection:
    pass


class _FakePsycopg2Cursor:
    def __init__(self, connection: _FakePsycopg2Connection) -> None:
        self.connection = connection


def _install_fake_psycopg3() -> ModuleType:
    """Register a fake psycopg (v3) module."""
    mock_module = ModuleType("psycopg")
    mock_module.Cursor = _FakePsycopg3Cursor  # type: ignore[attr-defined]  # dynamic test module setup
    mock_module.Connection = _FakePsycopg3Connection  # type: ignore[attr-defined]  # dynamic test module setup
    sys.modules["psycopg"] = mock_module
    return mock_module


def _install_fake_psycopg2() -> ModuleType:
    """Register a fake psycopg2 module with the extensions submodule."""
    psycopg2_mod = ModuleType("psycopg2")
    ext_mod = ModuleType("psycopg2.extensions")
    ext_mod.cursor = _FakePsycopg2Cursor  # type: ignore[attr-defined]  # dynamic test module setup
    ext_mod.connection = _FakePsycopg2Connection  # type: ignore[attr-defined]  # dynamic test module setup
    psycopg2_mod.extensions = ext_mod  # type: ignore[attr-defined]  # dynamic test module setup
    sys.modules["psycopg2"] = psycopg2_mod
    sys.modules["psycopg2.extensions"] = ext_mod
    return psycopg2_mod


def _uninstall_fakes(
    keys: tuple[str, ...],
    saved: dict[str, ModuleType | None],
) -> None:
    for key in keys:
        if saved[key] is not None:
            sys.modules[key] = saved[key]  # type: ignore[assignment]  # restoring saved module
        else:
            sys.modules.pop(key, None)


# ---------------------------------------------------------------------------
# _detect_driver_and_extract_connection — psycopg (v3)
# ---------------------------------------------------------------------------


def test_psycopg3_cursor_returns_psycopg_driver_and_connection() -> None:
    """A psycopg (v3) cursor is detected as 'psycopg' and its .connection returned."""
    saved = {"psycopg": sys.modules.get("psycopg")}
    _install_fake_psycopg3()
    try:
        conn = _FakePsycopg3Connection()
        cursor = _FakePsycopg3Cursor(conn)

        # --- Assert ---
        driver, result = _detect_driver_and_extract_connection(cursor)
        assert driver == "psycopg"
        assert result is conn
    finally:
        _uninstall_fakes(("psycopg",), saved)


def test_psycopg3_connection_returns_psycopg_driver_unchanged() -> None:
    """A psycopg (v3) connection is detected as 'psycopg' and returned as-is."""
    saved = {"psycopg": sys.modules.get("psycopg")}
    _install_fake_psycopg3()
    try:
        conn = _FakePsycopg3Connection()

        # --- Assert ---
        driver, result = _detect_driver_and_extract_connection(conn)
        assert driver == "psycopg"
        assert result is conn
    finally:
        _uninstall_fakes(("psycopg",), saved)


# ---------------------------------------------------------------------------
# _detect_driver_and_extract_connection — psycopg2 (B6)
# ---------------------------------------------------------------------------


def test_psycopg2_cursor_returns_psycopg2_driver_and_connection() -> None:
    """A psycopg2 cursor is detected as 'psycopg2' and its .connection returned."""
    saved = {
        "psycopg2": sys.modules.get("psycopg2"),
        "psycopg2.extensions": sys.modules.get("psycopg2.extensions"),
    }
    _install_fake_psycopg2()
    try:
        conn = _FakePsycopg2Connection()
        cursor = _FakePsycopg2Cursor(conn)

        # --- Assert ---
        driver, result = _detect_driver_and_extract_connection(cursor)
        assert driver == "psycopg2"
        assert result is conn
    finally:
        _uninstall_fakes(("psycopg2", "psycopg2.extensions"), saved)


def test_psycopg2_connection_returns_psycopg2_driver_unchanged() -> None:
    """A psycopg2 connection is detected as 'psycopg2' and returned as-is."""
    saved = {
        "psycopg2": sys.modules.get("psycopg2"),
        "psycopg2.extensions": sys.modules.get("psycopg2.extensions"),
    }
    _install_fake_psycopg2()
    try:
        conn = _FakePsycopg2Connection()

        # --- Assert ---
        driver, result = _detect_driver_and_extract_connection(conn)
        assert driver == "psycopg2"
        assert result is conn
    finally:
        _uninstall_fakes(("psycopg2", "psycopg2.extensions"), saved)


def test_psycopg2_cursor_subclass_is_accepted() -> None:
    """A subclass of the psycopg2 cursor base type (e.g. DictCursor) is dispatched correctly."""
    saved = {
        "psycopg2": sys.modules.get("psycopg2"),
        "psycopg2.extensions": sys.modules.get("psycopg2.extensions"),
    }
    _install_fake_psycopg2()
    try:

        class _SubclassedCursor(_FakePsycopg2Cursor):
            pass

        conn = _FakePsycopg2Connection()
        cursor = _SubclassedCursor(conn)

        # --- Assert ---
        driver, result = _detect_driver_and_extract_connection(cursor)
        assert driver == "psycopg2"
        assert result is conn
    finally:
        _uninstall_fakes(("psycopg2", "psycopg2.extensions"), saved)


# ---------------------------------------------------------------------------
# Both drivers installed — selection by object type
# ---------------------------------------------------------------------------


def test_driver_selected_by_object_type_when_both_installed() -> None:
    """When both psycopg and psycopg2 are present, the object's type chooses the driver."""
    saved = {
        "psycopg": sys.modules.get("psycopg"),
        "psycopg2": sys.modules.get("psycopg2"),
        "psycopg2.extensions": sys.modules.get("psycopg2.extensions"),
    }
    _install_fake_psycopg3()
    _install_fake_psycopg2()
    try:
        # --- Assert ---
        v3_driver, _ = _detect_driver_and_extract_connection(_FakePsycopg3Connection())
        v2_driver, _ = _detect_driver_and_extract_connection(_FakePsycopg2Connection())
        assert v3_driver == "psycopg"
        assert v2_driver == "psycopg2"
    finally:
        _uninstall_fakes(("psycopg", "psycopg2", "psycopg2.extensions"), saved)


# ---------------------------------------------------------------------------
# Error paths
# ---------------------------------------------------------------------------


def test_no_drivers_installed_raises_importerror() -> None:
    """When neither psycopg nor psycopg2 can be imported, raise ImportError."""
    saved = {
        "psycopg": sys.modules.get("psycopg"),
        "psycopg2": sys.modules.get("psycopg2"),
    }
    sys.modules["psycopg"] = None  # type: ignore[assignment]  # simulate missing
    sys.modules["psycopg2"] = None  # type: ignore[assignment]  # simulate missing
    try:
        # --- Assert ---
        with pytest.raises(ImportError, match="psycopg"):
            _detect_driver_and_extract_connection(object())
    finally:
        _uninstall_fakes(("psycopg", "psycopg2"), saved)


def test_unrelated_object_raises_typeerror_with_driver_list() -> None:
    """An object matching neither driver raises TypeError listing installed drivers."""
    saved = {
        "psycopg": sys.modules.get("psycopg"),
        "psycopg2": sys.modules.get("psycopg2"),
        "psycopg2.extensions": sys.modules.get("psycopg2.extensions"),
    }
    _install_fake_psycopg3()
    _install_fake_psycopg2()
    try:
        # --- Assert ---
        with pytest.raises(TypeError, match="Expected a psycopg or psycopg2"):
            _detect_driver_and_extract_connection("not a cursor")
    finally:
        _uninstall_fakes(("psycopg", "psycopg2", "psycopg2.extensions"), saved)


# ---------------------------------------------------------------------------
# Backwards-compatibility shim
# ---------------------------------------------------------------------------


def test_extract_connection_backcompat_returns_connection_only() -> None:
    """_extract_connection (deprecated) returns just the connection, no driver."""
    saved = {"psycopg": sys.modules.get("psycopg")}
    _install_fake_psycopg3()
    try:
        conn = _FakePsycopg3Connection()
        cursor = _FakePsycopg3Cursor(conn)

        # --- Assert ---
        result = _extract_connection(cursor)
        assert result is conn
    finally:
        _uninstall_fakes(("psycopg",), saved)


# ---------------------------------------------------------------------------
# B7 — from_psycopg picks the driver URL and restores do_rollback
# ---------------------------------------------------------------------------


def test_from_psycopg_uses_psycopg3_url_for_psycopg3_object(
    mocker: MockerFixture,
) -> None:
    """from_psycopg picks the postgresql+psycopg URL when given a v3 object."""
    saved = {"psycopg": sys.modules.get("psycopg")}
    _install_fake_psycopg3()
    try:
        mocked = mocker.patch("sqldataclass.compat.create_engine", return_value=create_engine("sqlite://"))
        from_psycopg(_FakePsycopg3Connection())

        # --- Assert ---
        url = mocked.call_args.args[0]
        assert url == "postgresql+psycopg://"
    finally:
        _uninstall_fakes(("psycopg",), saved)


def test_from_psycopg_uses_psycopg2_url_for_psycopg2_object(
    mocker: MockerFixture,
) -> None:
    """from_psycopg picks the postgresql+psycopg2 URL when given a v2 object."""
    saved = {
        "psycopg2": sys.modules.get("psycopg2"),
        "psycopg2.extensions": sys.modules.get("psycopg2.extensions"),
    }
    _install_fake_psycopg2()
    try:
        mocked = mocker.patch("sqldataclass.compat.create_engine", return_value=create_engine("sqlite://"))
        from_psycopg(_FakePsycopg2Connection())

        # --- Assert ---
        url = mocked.call_args.args[0]
        assert url == "postgresql+psycopg2://"
    finally:
        _uninstall_fakes(("psycopg2", "psycopg2.extensions"), saved)


def test_from_psycopg_restores_do_rollback_even_if_connect_raises(
    mocker: MockerFixture,
) -> None:
    """If connecting raises, the engine's dialect gets its own do_rollback back."""
    saved = {"psycopg": sys.modules.get("psycopg")}
    _install_fake_psycopg3()
    try:

        def _failing_creator() -> sqlite3.Connection:
            raise RuntimeError("simulated failure")

        engine = create_engine("sqlite://", creator=_failing_creator)
        mocker.patch("sqldataclass.compat.create_engine", return_value=engine)
        with pytest.raises(RuntimeError, match="simulated failure"):
            from_psycopg(_FakePsycopg3Connection())

        # --- Assert ---
        assert engine.dialect.do_rollback.__func__ is type(engine.dialect).do_rollback
    finally:
        _uninstall_fakes(("psycopg",), saved)


# ---------------------------------------------------------------------------
# The caller's transaction survives the wrapper. A sqlite3 connection stands
# in for the psycopg connection, so the real SA engine and pool run in CI
# without PostgreSQL.
# ---------------------------------------------------------------------------


@pytest.fixture
def caller_connection(mocker: MockerFixture) -> Iterator[sqlite3.Connection]:
    """A sqlite3 connection accepted by from_psycopg, inside a transaction with one uncommitted row."""
    fake_psycopg = ModuleType("psycopg")
    fake_psycopg.Cursor = sqlite3.Cursor  # type: ignore[attr-defined]  # dynamic test module setup
    fake_psycopg.Connection = sqlite3.Connection  # type: ignore[attr-defined]  # dynamic test module setup
    mocker.patch.dict(sys.modules, {"psycopg": fake_psycopg})
    mocker.patch("sqldataclass.compat._PSYCOPG3_URL", "sqlite://")
    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE probe (name TEXT)")
    connection.commit()
    connection.execute("INSERT INTO probe VALUES ('written by caller')")
    yield connection
    connection.close()


def _committed_names(connection: sqlite3.Connection) -> list[str]:
    """Commit the caller's transaction and return the names in the probe table."""
    connection.commit()
    return [name for (name,) in connection.execute("SELECT name FROM probe ORDER BY rowid")]


def test_closing_from_psycopg_connection_keeps_caller_transaction(caller_connection: sqlite3.Connection) -> None:
    """Closing the wrapper leaves the caller's transaction open, with the writes from both sides."""
    with from_psycopg(caller_connection) as sa_connection:
        sa_connection.exec_driver_sql("INSERT INTO probe VALUES ('written through wrapper')")

    # --- Assert ---
    assert caller_connection.in_transaction
    assert _committed_names(caller_connection) == ["written by caller", "written through wrapper"]


def test_garbage_collected_from_psycopg_connection_keeps_caller_transaction(
    caller_connection: sqlite3.Connection,
) -> None:
    """Dropping the wrapper without closing it leaves the caller's transaction open."""
    sa_connection = from_psycopg(caller_connection)
    sa_connection.exec_driver_sql("SELECT count(*) FROM probe").scalar()
    del sa_connection
    gc.collect()

    # --- Assert ---
    assert caller_connection.in_transaction
    assert _committed_names(caller_connection) == ["written by caller"]


def test_from_psycopg_sees_caller_uncommitted_write(caller_connection: sqlite3.Connection) -> None:
    """Wrapping does not roll back: the wrapper reads the caller's uncommitted row."""
    sa_connection = from_psycopg(caller_connection)

    # --- Assert ---
    assert sa_connection.exec_driver_sql("SELECT count(*) FROM probe").scalar() == 1


def test_explicit_rollback_on_from_psycopg_connection_rolls_back(caller_connection: sqlite3.Connection) -> None:
    """An explicit rollback() on the wrapper still rolls back the shared transaction."""
    sa_connection = from_psycopg(caller_connection)
    sa_connection.exec_driver_sql("INSERT INTO probe VALUES ('written through wrapper')")
    sa_connection.rollback()

    # --- Assert ---
    assert not caller_connection.in_transaction
    assert _committed_names(caller_connection) == []
