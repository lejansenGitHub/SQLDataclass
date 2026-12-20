"""Unit tests for many-to-one targets shared by primary key within one load, on SQLite in-memory."""

from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import create_engine, insert
from sqlalchemy.engine import Connection

from sqldataclass import Field, Relationship, SQLDataclass


class ShLeague(SQLDataclass, table=True):
    __tablename__ = "sh_leagues"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class ShClub(SQLDataclass, table=True):
    __tablename__ = "sh_clubs"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    league: ShLeague | None = Relationship()


class ShPlayer(SQLDataclass, table=True):
    __tablename__ = "sh_players"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    club: ShClub | None = Relationship()


class ShTransfer(SQLDataclass, table=True):
    """Two relationships to the same target class."""

    __tablename__ = "sh_transfers"
    id: int | None = Field(default=None, primary_key=True)
    buying_club: ShClub | None = Relationship()
    selling_club: ShClub | None = Relationship()


class ShRegion(SQLDataclass, table=True):
    """A target without a primary key, referenced through a unique column."""

    __tablename__ = "sh_regions"
    code: str = Field(default="", unique=True)
    name: str = ""


class ShStadium(SQLDataclass, table=True):
    __tablename__ = "sh_stadiums"
    id: int | None = Field(default=None, primary_key=True)
    region_code: str | None = Field(default=None, foreign_key="sh_regions.code")
    region: ShRegion | None = Relationship(foreign_key="region_code")


class ShFixture(SQLDataclass, table=True):
    """A target with a composite primary key, referenced through a unique column."""

    __tablename__ = "sh_fixtures"
    season: int = Field(primary_key=True)
    round: int = Field(primary_key=True)
    code: str = Field(default="", unique=True)


class ShTicket(SQLDataclass, table=True):
    __tablename__ = "sh_tickets"
    id: int | None = Field(default=None, primary_key=True)
    fixture_code: str | None = Field(default=None, foreign_key="sh_fixtures.code")
    fixture: ShFixture | None = Relationship(foreign_key="fixture_code")


@contextmanager
def _connection() -> Iterator[Connection]:
    """Connection to a fresh in-memory database with leagues 1-2 and clubs 1-3 (clubs 1 and 2 in league 1)."""
    engine = create_engine("sqlite:///:memory:")
    tables = [
        ShLeague.__table__,
        ShClub.__table__,
        ShPlayer.__table__,
        ShTransfer.__table__,
        ShRegion.__table__,
        ShStadium.__table__,
        ShFixture.__table__,
        ShTicket.__table__,
    ]
    SQLDataclass.metadata.create_all(engine, tables=tables)
    try:
        with engine.connect() as conn:
            conn.execute(insert(ShLeague.__table__), [{"id": 1, "name": "north"}, {"id": 2, "name": "south"}])
            clubs = [
                {"id": 1, "name": "owls", "league_id": 1},
                {"id": 2, "name": "hawks", "league_id": 1},
                {"id": 3, "name": "crows", "league_id": 2},
            ]
            conn.execute(insert(ShClub.__table__), clubs)
            yield conn
    finally:
        engine.dispose()


def test_players_of_one_club_share_one_club_object() -> None:
    """Six players in two clubs load two club objects; mutating one player's club shows on its clubmates."""
    # --- Arrange ---
    with _connection() as conn:
        players = [{"id": player_id, "name": f"p{player_id}", "club_id": 1 + player_id % 2} for player_id in range(6)]
        conn.execute(insert(ShPlayer.__table__), players)

        # --- Act ---
        loaded = ShPlayer.load_all(conn, order_by=ShPlayer.c.id)

    # --- Assert ---
    clubs = [player.club for player in loaded]
    assert [club.name if club is not None else None for club in clubs] == ["owls", "hawks"] * 3
    assert len({id(club) for club in clubs}) == 2
    assert loaded[0].club is loaded[2].club is loaded[4].club
    assert loaded[1].club is loaded[3].club is loaded[5].club
    assert loaded[0].club is not None
    loaded[0].club.name = "renamed owls"
    assert loaded[4].club is not None
    assert loaded[4].club.name == "renamed owls"


def test_null_foreign_key_stays_none_next_to_shared_targets() -> None:
    """A player without a club loads ``club=None`` while the clubmates around it share their club."""
    # --- Arrange ---
    with _connection() as conn:
        players = [
            {"id": 1, "name": "a", "club_id": 1},
            {"id": 2, "name": "b", "club_id": None},
            {"id": 3, "name": "c", "club_id": 1},
        ]
        conn.execute(insert(ShPlayer.__table__), players)

        # --- Act ---
        first, without_club, third = ShPlayer.load_all(conn, order_by=ShPlayer.c.id)

    # --- Assert ---
    assert without_club.club is None
    assert first.club is not None
    assert first.club is third.club


def test_two_relationships_to_one_class_share_the_target() -> None:
    """Each relationship loads its own club; one club reached through either relationship is one object."""
    # --- Arrange ---
    with _connection() as conn:
        transfers = [
            {"id": 1, "buying_club_id": 1, "selling_club_id": 2},
            {"id": 2, "buying_club_id": 2, "selling_club_id": 3},
            {"id": 3, "buying_club_id": 3, "selling_club_id": 3},
        ]
        conn.execute(insert(ShTransfer.__table__), transfers)

        # --- Act ---
        first, second, third = ShTransfer.load_all(conn, order_by=ShTransfer.c.id)

    # --- Assert ---
    pairs = [(transfer.buying_club, transfer.selling_club) for transfer in (first, second, third)]
    names = [tuple(club.name if club is not None else None for club in pair) for pair in pairs]
    assert names == [("owls", "hawks"), ("hawks", "crows"), ("crows", "crows")]
    assert first.buying_club is not first.selling_club
    assert first.selling_club is second.buying_club
    assert second.selling_club is third.buying_club is third.selling_club


def test_load_one_shares_the_target_of_two_relationships() -> None:
    """``load_one`` hands out one club object for both relationships of the loaded row."""
    # --- Arrange ---
    with _connection() as conn:
        conn.execute(insert(ShTransfer.__table__), [{"id": 1, "buying_club_id": 3, "selling_club_id": 3}])

        # --- Act ---
        transfer = ShTransfer.load_one(conn, where=ShTransfer.c.id == 1)

    # --- Assert ---
    assert transfer is not None
    assert transfer.buying_club is not None
    assert transfer.buying_club.name == "crows"
    assert transfer.buying_club is transfer.selling_club


def test_chained_many_to_one_shares_targets_at_every_level() -> None:
    """Players share their club, and clubs of one league share the league loaded for the chain."""
    # --- Arrange ---
    with _connection() as conn:
        players = [{"id": player_id, "name": f"p{player_id}", "club_id": 1 + player_id % 3} for player_id in range(6)]
        conn.execute(insert(ShPlayer.__table__), players)

        # --- Act ---
        loaded = ShPlayer.load_all(conn, order_by=ShPlayer.c.id)

    # --- Assert ---
    clubs = [player.club for player in loaded]
    assert all(club is not None for club in clubs)
    leagues = [club.league for club in clubs if club is not None]
    assert [league.name if league is not None else None for league in leagues] == ["north", "north", "south"] * 2
    assert len({id(club) for club in clubs}) == 3
    assert len({id(league) for league in leagues}) == 2
    assert leagues[0] is leagues[1]


def test_target_with_composite_primary_key_is_shared_per_key() -> None:
    """Tickets of one fixture share it; a fixture with the same season but another round is another object."""
    # --- Arrange ---
    with _connection() as conn:
        fixtures = [{"season": 1, "round": 1, "code": "a"}, {"season": 1, "round": 2, "code": "b"}]
        conn.execute(insert(ShFixture.__table__), fixtures)
        tickets = [{"id": 1, "fixture_code": "a"}, {"id": 2, "fixture_code": "a"}, {"id": 3, "fixture_code": "b"}]
        conn.execute(insert(ShTicket.__table__), tickets)

        # --- Act ---
        first, second, third = ShTicket.load_all(conn, order_by=ShTicket.c.id)

    # --- Assert ---
    assert first.fixture == ShFixture(season=1, round=1, code="a")
    assert first.fixture is second.fixture
    assert third.fixture == ShFixture(season=1, round=2, code="b")
    assert third.fixture is not first.fixture


def test_target_without_primary_key_still_loads() -> None:
    """A many-to-one target without a primary key has no key to share by; each row still gets its target."""
    # --- Arrange ---
    with _connection() as conn:
        conn.execute(insert(ShRegion.__table__), [{"code": "n", "name": "north"}])
        conn.execute(insert(ShStadium.__table__), [{"id": 1, "region_code": "n"}, {"id": 2, "region_code": None}])

        # --- Act ---
        with_region, without_region = ShStadium.load_all(conn, order_by=ShStadium.c.id)

    # --- Assert ---
    assert with_region.region == ShRegion(code="n", name="north")
    assert without_region.region is None
