"""Unit tests for ``load_all`` and ``load_one`` with ``relationships=``, the top-level relationships to load; SQLite."""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Literal

import pytest
from sqlalchemy import MetaData, create_engine, event, insert
from sqlalchemy.engine import Connection

from sqldataclass import Field, Relationship, SQLDataclass, SQLModel
from sqldataclass import model as _model


class LrLeague(SQLDataclass, table=True):
    __tablename__ = "lr_leagues"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class LrTeam(SQLDataclass, table=True):
    __tablename__ = "lr_teams"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    league_id: int | None = Field(default=None, foreign_key="lr_leagues.id")
    league: LrLeague | None = Relationship()


class LrTag(SQLDataclass, table=True):
    __tablename__ = "lr_tags"
    id: int | None = Field(default=None, primary_key=True)
    label: str = ""


class LrHeroTagLink(SQLDataclass, table=True):
    __tablename__ = "lr_hero_tag_links"
    id: int | None = Field(default=None, primary_key=True)
    hero_id: int = Field(foreign_key="lr_heroes.id")
    tag_id: int = Field(foreign_key="lr_tags.id")


class LrEffect(SQLDataclass, table=True):
    __tablename__ = "lr_effects"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    power_id: int | None = Field(default=None, foreign_key="lr_powers.id")


class LrPower(SQLDataclass, table=True):
    __tablename__ = "lr_powers"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    hero_id: int | None = Field(default=None, foreign_key="lr_heroes.id")
    effects: list[LrEffect] = Relationship()


class LrHero(SQLDataclass, table=True):
    """One relationship of each kind: many-to-one (with its own chain), one-to-many, many-to-many."""

    __tablename__ = "lr_heroes"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    team_id: int | None = Field(default=None, foreign_key="lr_teams.id")
    team: LrTeam | None = Relationship()
    powers: list[LrPower] = Relationship()
    tags: list[LrTag] = Relationship(link_model=LrHeroTagLink)


class LrVehicle(SQLDataclass, table=True):
    """Single-table inheritance base with a relationship."""

    __tablename__ = "lr_vehicles"
    __discriminator__ = "type"
    id: int | None = Field(default=None, primary_key=True)
    type: str = ""
    team_id: int | None = Field(default=None, foreign_key="lr_teams.id")
    team: LrTeam | None = Relationship()


class LrCar(LrVehicle):
    __discriminator_value__ = "car"
    doors: int | None = None


class LrPerson(SQLDataclass, table=True):
    __tablename__ = "lr_persons"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class LrEmployee(LrPerson, table=True):
    """Joined-table inheritance child with a relationship."""

    __tablename__ = "lr_employees"
    badge: str = ""
    team_id: int | None = Field(default=None, foreign_key="lr_teams.id")
    team: LrTeam | None = Relationship()


class LrCardPayment(SQLDataclass, table=True):
    __tablename__ = "lr_card_payments"
    id: int = Field(primary_key=True, foreign_key="lr_orders.id")
    method: Literal["card"] = "card"
    last_four: str = ""


class LrBankPayment(SQLDataclass, table=True):
    __tablename__ = "lr_bank_payments"
    id: int = Field(primary_key=True, foreign_key="lr_orders.id")
    method: Literal["bank"] = "bank"
    iban: str = ""


class LrOrder(SQLDataclass, table=True):
    """A discriminated union relationship: required, it has no default."""

    __tablename__ = "lr_orders"
    id: int | None = Field(default=None, primary_key=True)
    method: str = ""
    payment: LrCardPayment | LrBankPayment = Relationship(discriminator="method")


_sqlmodel_metadata = MetaData()


class LrModelTeam(SQLModel, table=True):
    __tablename__ = "lr_model_teams"
    metadata = _sqlmodel_metadata
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class LrModelHero(SQLModel, table=True):
    __tablename__ = "lr_model_heroes"
    metadata = _sqlmodel_metadata
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    team_id: int | None = Field(default=None, foreign_key="lr_model_teams.id")
    team: LrModelTeam | None = Relationship()


class _SelectRecorder:
    """Records the SELECT statements an engine executes; a ``before_cursor_execute`` listener."""

    def __init__(self) -> None:
        self.statements: list[str] = []

    def __call__(self, _connection: object, _cursor: object, statement: str, *_arguments: object) -> None:
        if statement.lstrip().upper().startswith("SELECT"):
            self.statements.append(statement)


@contextmanager
def _recorded_selects(conn: Connection) -> Iterator[_SelectRecorder]:
    """Record the SELECT statements executed on *conn*'s engine inside the block."""
    recorder = _SelectRecorder()
    event.listen(conn.engine, "before_cursor_execute", recorder)
    try:
        yield recorder
    finally:
        event.remove(conn.engine, "before_cursor_execute", recorder)


@contextmanager
def _connection() -> Iterator[Connection]:
    """Connection to a fresh in-memory database.

    League 1; teams 1 and 2 in league 1; hero 1 in team 1 with power "flight" (effect "lift") and tag "fast",
    hero 2 in team 2, hero 3 without a team; car 1 and employee 1 in team 1; order 1 paid by card.
    """
    engine = create_engine("sqlite:///:memory:")
    tables = [
        LrLeague.__table__,
        LrTeam.__table__,
        LrTag.__table__,
        LrHero.__table__,
        LrHeroTagLink.__table__,
        LrPower.__table__,
        LrEffect.__table__,
        LrVehicle.__table__,
        LrPerson.__table__,
        LrEmployee.__table__,
        LrOrder.__table__,
        LrCardPayment.__table__,
        LrBankPayment.__table__,
    ]
    SQLDataclass.metadata.create_all(engine, tables=tables)
    _sqlmodel_metadata.create_all(engine)
    try:
        with engine.connect() as conn:
            conn.execute(insert(LrLeague.__table__), [{"id": 1, "name": "north"}])
            conn.execute(
                insert(LrTeam.__table__),
                [{"id": 1, "name": "a", "league_id": 1}, {"id": 2, "name": "b", "league_id": 1}],
            )
            heroes = [
                {"id": 1, "name": "x", "team_id": 1},
                {"id": 2, "name": "y", "team_id": 2},
                {"id": 3, "name": "z", "team_id": None},
            ]
            conn.execute(insert(LrHero.__table__), heroes)
            conn.execute(insert(LrPower.__table__), [{"id": 1, "name": "flight", "hero_id": 1}])
            conn.execute(insert(LrEffect.__table__), [{"id": 1, "name": "lift", "power_id": 1}])
            conn.execute(insert(LrTag.__table__), [{"id": 1, "label": "fast"}])
            conn.execute(insert(LrHeroTagLink.__table__), [{"hero_id": 1, "tag_id": 1}])
            conn.execute(insert(LrVehicle.__table__), [{"id": 1, "type": "car", "team_id": 1}])
            conn.execute(insert(LrPerson.__table__), [{"id": 1, "name": "e"}])
            conn.execute(insert(LrEmployee.__table__), [{"id": 1, "badge": "b1", "team_id": 1}])
            conn.execute(insert(LrModelTeam.__table__), [{"id": 1, "name": "a"}])
            conn.execute(insert(LrModelHero.__table__), [{"id": 1, "name": "x", "team_id": 1}])
            conn.execute(insert(LrOrder.__table__), [{"id": 1, "method": "card"}])
            conn.execute(insert(LrCardPayment.__table__), [{"id": 1, "method": "card", "last_four": "4242"}])
            yield conn
    finally:
        engine.dispose()


def test_load_all_without_relationships_loads_every_relationship() -> None:
    """The default ``relationships=None`` loads every relationship, as before the parameter existed."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        heroes = LrHero.load_all(conn, order_by=LrHero.c.id)

    # --- Assert ---
    assert heroes[0].team is not None
    assert heroes[0].team.league is not None
    assert heroes[0].team.league.name == "north"
    assert [power.name for power in heroes[0].powers] == ["flight"]
    assert [tag.label for tag in heroes[0].tags] == ["fast"]


def test_load_all_with_no_relationships_issues_only_the_main_query() -> None:
    """``relationships=set()`` reads the hero table alone: one SELECT, no JOIN."""
    # --- Arrange ---
    with _connection() as conn, _recorded_selects(conn) as recorder:
        # --- Act ---
        LrHero.load_all(conn, relationships=set())

    # --- Assert ---
    assert len(recorder.statements) == 1
    assert "JOIN" not in recorder.statements[0]


def test_load_all_with_no_relationships_keeps_declared_defaults_and_foreign_keys() -> None:
    """Skipped fields keep their declared default (``Relationship()`` declares None); the FK column still loads."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        heroes = LrHero.load_all(conn, order_by=LrHero.c.id, relationships=set())

    # --- Assert ---
    assert [hero.team_id for hero in heroes] == [1, 2, None]
    assert [hero.team for hero in heroes] == [None, None, None]
    assert [hero.powers for hero in heroes] == [None, None, None]
    assert [hero.tags for hero in heroes] == [None, None, None]


def test_load_all_with_many_to_one_loads_it_with_its_chain() -> None:
    """``{"team"}`` joins the team only, then loads the team's league; powers and tags keep their defaults."""
    # --- Arrange ---
    with _connection() as conn, _recorded_selects(conn) as recorder:
        # --- Act ---
        heroes = LrHero.load_all(conn, order_by=LrHero.c.id, relationships={"team"})

    # --- Assert ---
    assert heroes[0].team is not None
    assert heroes[0].team.league is not None
    assert heroes[0].team.league.name == "north"
    assert heroes[0].powers is None
    assert heroes[0].tags is None
    assert len(recorder.statements) == 2
    assert "JOIN lr_teams" in recorder.statements[0]
    assert "FROM lr_leagues" in recorder.statements[1]


def test_load_all_with_one_to_many_loads_only_that_collection() -> None:
    """``{"powers"}`` reads heroes without a JOIN and loads only the powers, each with its own effects."""
    # --- Arrange ---
    with _connection() as conn, _recorded_selects(conn) as recorder:
        # --- Act ---
        heroes = LrHero.load_all(conn, order_by=LrHero.c.id, relationships={"powers"})

    # --- Assert ---
    assert [[power.name for power in hero.powers] for hero in heroes] == [["flight"], [], []]
    assert [effect.name for effect in heroes[0].powers[0].effects] == ["lift"]
    assert [hero.team for hero in heroes] == [None, None, None]
    assert [hero.team_id for hero in heroes] == [1, 2, None]
    assert heroes[0].tags is None
    assert len(recorder.statements) == 3
    assert "JOIN" not in recorder.statements[0]
    assert "FROM lr_powers" in recorder.statements[1]
    assert "FROM lr_effects" in recorder.statements[2]


def test_load_all_with_many_to_many_loads_only_that_collection() -> None:
    """``{"tags"}`` loads only the tags through the link table."""
    # --- Arrange ---
    with _connection() as conn, _recorded_selects(conn) as recorder:
        # --- Act ---
        heroes = LrHero.load_all(conn, order_by=LrHero.c.id, relationships={"tags"})

    # --- Assert ---
    assert [[tag.label for tag in hero.tags] for hero in heroes] == [["fast"], [], []]
    assert [hero.team for hero in heroes] == [None, None, None]
    assert heroes[0].powers is None
    assert len(recorder.statements) == 2
    assert "JOIN" not in recorder.statements[0]


def test_load_all_with_unknown_relationship_raises() -> None:
    """A name that is not a relationship of the model raises instead of being ignored."""
    # --- Arrange ---
    with _connection() as conn, pytest.raises(ValueError, match="LrHero has no relationship 'name', 'teams'"):
        # --- Act ---
        LrHero.load_all(conn, relationships={"team", "teams", "name"})


def test_load_all_with_no_relationships_on_single_table_subtype() -> None:
    """A single-table inheritance subtype skips the relationship it inherits."""
    # --- Arrange ---
    with _connection() as conn, _recorded_selects(conn) as recorder:
        # --- Act ---
        cars = LrCar.load_all(conn, relationships=set())

    # --- Assert ---
    assert [(car.team_id, car.team) for car in cars] == [(1, None)]
    assert len(recorder.statements) == 1


def test_load_all_with_no_relationships_on_joined_table_child() -> None:
    """A joined-table inheritance child skips its relationship: no reload query."""
    # --- Arrange ---
    with _connection() as conn, _recorded_selects(conn) as recorder:
        # --- Act ---
        employees = LrEmployee.load_all(conn, relationships=set())

    # --- Assert ---
    assert [(employee.team_id, employee.team, employee.badge) for employee in employees] == [(1, None, "b1")]
    assert len(recorder.statements) == 1


def test_load_all_with_many_to_one_on_joined_table_child() -> None:
    """A joined-table inheritance child loads a selected relationship."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        employees = LrEmployee.load_all(conn, relationships={"team"})

    # --- Assert ---
    assert employees[0].team is not None
    assert employees[0].team.name == "a"


def test_sqlmodel_load_all_with_no_relationships() -> None:
    """The ``SQLModel`` variant shares the attached ``load_all`` and skips the relationship too."""
    # --- Arrange ---
    with _connection() as conn, _recorded_selects(conn) as recorder:
        # --- Act ---
        heroes = LrModelHero.load_all(conn, relationships=set())
        loaded_heroes = LrModelHero.load_all(conn)

    # --- Assert ---
    assert [(hero.team_id, hero.team) for hero in heroes] == [(1, None)]
    assert loaded_heroes[0].team is not None
    assert len(recorder.statements) == 2


def test_load_all_without_connection_passes_relationships_on() -> None:
    """With a bound engine and no connection, the selection still applies."""
    # --- Arrange ---
    with _connection() as conn:
        SQLDataclass.bind(conn.engine)
        try:
            # --- Act ---
            heroes = LrHero.load_all(order_by=LrHero.c.id, relationships=set())
        finally:
            _model._BOUND_ENGINE = None

    # --- Assert ---
    assert [(hero.team_id, hero.team) for hero in heroes] == [(1, None), (2, None), (None, None)]


def test_load_all_skipping_relationship_without_default_raises() -> None:
    """A required relationship (no default to keep) cannot be skipped."""
    # --- Arrange ---
    with _connection() as conn, pytest.raises(ValueError, match="LrOrder.payment has no default"):
        # --- Act ---
        LrOrder.load_all(conn, relationships=set())


def test_load_all_selecting_relationship_without_default() -> None:
    """Naming the required relationship loads it."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        orders = LrOrder.load_all(conn, relationships={"payment"})

    # --- Assert ---
    assert isinstance(orders[0].payment, LrCardPayment)
    assert orders[0].payment.last_four == "4242"


def test_load_one_with_many_to_one_loads_it_with_its_chain() -> None:
    """``load_one`` with ``{"team"}`` loads the team and its league; powers and tags keep their defaults."""
    # --- Arrange ---
    with _connection() as conn:
        # --- Act ---
        hero = LrHero.load_one(conn, where=LrHero.c.id == 1, relationships={"team"})

    # --- Assert ---
    assert hero is not None
    assert hero.team is not None
    assert hero.team.league is not None
    assert hero.team.league.name == "north"
    assert hero.powers is None
    assert hero.tags is None


def test_load_one_with_no_relationships_issues_only_the_main_query() -> None:
    """``load_one`` with ``relationships=set()`` reads the hero row alone; the FK column still loads."""
    # --- Arrange ---
    with _connection() as conn, _recorded_selects(conn) as recorder:
        # --- Act ---
        hero = LrHero.load_one(conn, where=LrHero.c.id == 1, relationships=set())

    # --- Assert ---
    assert hero is not None
    assert (hero.team_id, hero.team) == (1, None)
    assert hero.powers is None
    assert hero.tags is None
    assert len(recorder.statements) == 1
    assert "JOIN" not in recorder.statements[0]


def test_load_one_with_unknown_relationship_raises() -> None:
    """``load_one`` rejects a name that is not a relationship of the model."""
    # --- Arrange ---
    with _connection() as conn, pytest.raises(ValueError, match="LrHero has no relationship 'teams'"):
        # --- Act ---
        LrHero.load_one(conn, relationships={"teams"})


def test_load_one_skipping_relationship_without_default_raises() -> None:
    """``load_one`` cannot skip a required relationship either."""
    # --- Arrange ---
    with _connection() as conn, pytest.raises(ValueError, match="LrOrder.payment has no default"):
        # --- Act ---
        LrOrder.load_one(conn, relationships=set())


def test_load_one_without_connection_passes_relationships_on() -> None:
    """With a bound engine and no connection, ``load_one`` applies the selection too."""
    # --- Arrange ---
    with _connection() as conn:
        SQLDataclass.bind(conn.engine)
        try:
            # --- Act ---
            hero = LrHero.load_one(where=LrHero.c.id == 1, relationships=set())
        finally:
            _model._BOUND_ENGINE = None

    # --- Assert ---
    assert hero is not None
    assert (hero.team_id, hero.team) == (1, None)
