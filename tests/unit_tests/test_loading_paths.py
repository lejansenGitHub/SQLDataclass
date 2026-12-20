"""Unit tests for the multi-row loading paths built on row_dicts — SQLite in-memory."""

from collections.abc import Iterator
from contextlib import contextmanager

from pydantic import field_validator
from pydantic.dataclasses import dataclass as pydantic_dataclass
from sqlalchemy import MetaData, create_engine, insert, select, update
from sqlalchemy.engine import Connection

from sqldataclass import Field, Relationship, SQLDataclass, SQLModel
from sqldataclass.query import load_all


class LpTag(SQLDataclass, table=True):
    __tablename__ = "lp_tags"
    id: int | None = Field(default=None, primary_key=True)
    label: str = ""


class LpHeroTagLink(SQLDataclass, table=True):
    __tablename__ = "lp_hero_tag_links"
    id: int | None = Field(default=None, primary_key=True)
    hero_id: int = Field(foreign_key="lp_heroes.id")
    tag_id: int = Field(foreign_key="lp_tags.id")


class LpHero(SQLDataclass, table=True):
    __tablename__ = "lp_heroes"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    tags: list[LpTag] = Relationship(link_model=LpHeroTagLink)


class LpVehicle(SQLDataclass, table=True):
    __tablename__ = "lp_vehicles"
    __discriminator__ = "type"
    id: int | None = Field(default=None, primary_key=True)
    type: str = ""
    name: str = ""


class LpCar(LpVehicle):
    doors: int | None = None


class LpTruck(LpVehicle):
    payload: float | None = None


_sqlmodel_metadata = MetaData()


class LpModelHero(SQLModel, table=True):
    __tablename__ = "lp_model_heroes"
    metadata = _sqlmodel_metadata
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    display_name: str = Field(default="anonymous", column=False)


class LpStrippedHero(SQLDataclass, table=True):
    __tablename__ = "lp_stripped_heroes"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""

    @field_validator("name")
    @classmethod
    def strip_name(cls, name: str) -> str:
        return name.strip()


class LpStrippedModelHero(SQLModel, table=True):
    __tablename__ = "lp_stripped_model_heroes"
    metadata = _sqlmodel_metadata
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""

    @field_validator("name")
    @classmethod
    def strip_name(cls, name: str) -> str:
        return name.strip()


# Aliased fields: the column is named after the field, the alias is the external (JSON) name.


class LpProfile(SQLDataclass, table=True):
    __tablename__ = "lp_profiles"
    id: int | None = Field(default=None, primary_key=True)
    display_name: str = Field(default="", alias="displayName")


class LpTeam(SQLDataclass, table=True):
    __tablename__ = "lp_teams"
    id: int | None = Field(default=None, primary_key=True)
    team_name: str = Field(default="", alias="teamName")
    members: list["LpMember"] = Relationship(back_populates="team")


class LpMember(SQLDataclass, table=True):
    __tablename__ = "lp_members"
    id: int | None = Field(default=None, primary_key=True)
    nick_name: str = Field(default="", alias="nickName")
    team_id: int | None = Field(default=None, foreign_key="lp_teams.id")
    team: LpTeam | None = Relationship(back_populates="members")


class LpBadge(SQLDataclass, table=True):
    __tablename__ = "lp_badges"
    id: int | None = Field(default=None, primary_key=True)
    badge_label: str = Field(default="", alias="badgeLabel")


class LpMemberBadgeLink(SQLDataclass, table=True):
    __tablename__ = "lp_member_badge_links"
    id: int | None = Field(default=None, primary_key=True)
    member_id: int = Field(foreign_key="lp_badge_holders.id")
    badge_id: int = Field(foreign_key="lp_badges.id")


class LpBadgeHolder(SQLDataclass, table=True):
    __tablename__ = "lp_badge_holders"
    id: int | None = Field(default=None, primary_key=True)
    badges: list[LpBadge] = Relationship(link_model=LpMemberBadgeLink)


class LpAnimal(SQLDataclass, table=True):
    __tablename__ = "lp_animals"
    __discriminator__ = "kind"
    id: int | None = Field(default=None, primary_key=True)
    kind: str = ""


class LpDog(LpAnimal):
    pet_name: str = Field(default="", alias="petName")


class LpPerson(SQLDataclass, table=True):
    __tablename__ = "lp_persons"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class LpEmployee(LpPerson, table=True):
    __tablename__ = "lp_employees"
    badge_code: str = Field(default="", alias="badgeCode")


@pydantic_dataclass
class LpLabelled:
    """Not a table: a query labels its column with the alias."""

    display: str = Field(default="", alias="displayName")


class LpCounter(SQLDataclass, table=True):
    __tablename__ = "lp_counters"
    id: int | None = Field(default=None, primary_key=True)
    hits: int = Field(default=0, init=False)


@contextmanager
def _connection() -> Iterator[Connection]:
    """Connection to a fresh in-memory database; the engine is disposed afterwards."""
    engine = create_engine("sqlite:///:memory:")
    tables = [LpTag.__table__, LpHero.__table__, LpHeroTagLink.__table__, LpVehicle.__table__, LpStrippedHero.__table__]
    aliased_tables = [
        LpProfile.__table__,
        LpTeam.__table__,
        LpMember.__table__,
        LpBadge.__table__,
        LpBadgeHolder.__table__,
        LpMemberBadgeLink.__table__,
        LpAnimal.__table__,
        LpPerson.__table__,
        LpEmployee.__table__,
        LpCounter.__table__,
    ]
    SQLDataclass.metadata.create_all(engine, tables=[*tables, *aliased_tables])
    _sqlmodel_metadata.create_all(engine)
    try:
        with engine.connect() as conn:
            yield conn
    finally:
        engine.dispose()


def test_many_to_many_load_shares_one_instance_per_target() -> None:
    """Both heroes link tag 1; the PK cache must hand out the same LpTag instance to both."""
    # --- Arrange ---
    with _connection() as conn:
        conn.execute(insert(LpHero.__table__), [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}])
        conn.execute(insert(LpTag.__table__), [{"id": 1, "label": "fast"}, {"id": 2, "label": "loud"}])
        links = [{"hero_id": 1, "tag_id": 1}, {"hero_id": 1, "tag_id": 2}, {"hero_id": 2, "tag_id": 1}]
        conn.execute(insert(LpHeroTagLink.__table__), links)

        # --- Act ---
        heroes = {hero.id: hero for hero in LpHero.load_all(conn, order_by=LpHero.c.id)}

    # --- Assert ---
    assert sorted(tag.label for tag in heroes[1].tags) == ["fast", "loud"]
    assert [tag.label for tag in heroes[2].tags] == ["fast"]
    fast_of_first = next(tag for tag in heroes[1].tags if tag.id == 1)
    assert heroes[2].tags[0] is fast_of_first


def test_stream_on_sqlite_loads_like_the_default() -> None:
    """``stream=True`` streams only on PostgreSQL; on SQLite rows and subtypes come back unchanged."""
    # --- Arrange ---
    with _connection() as conn:
        rows = [
            {"id": 1, "type": "lpcar", "name": "civic", "doors": 4, "payload": None},
            {"id": 2, "type": "lptruck", "name": "f150", "doors": None, "payload": 1000.0},
        ]
        conn.execute(insert(LpVehicle.__table__), rows)

        # --- Act ---
        vehicles = LpVehicle.load_all(conn, order_by=LpVehicle.c.id, stream=True)

    # --- Assert ---
    assert [(type(vehicle), vehicle.name) for vehicle in vehicles] == [(LpCar, "civic"), (LpTruck, "f150")]


def test_single_table_inheritance_load_builds_each_row_as_its_subtype() -> None:
    """The ``type`` column selects the class, so each row comes back as LpCar or LpTruck with its own field."""
    # --- Arrange ---
    with _connection() as conn:
        rows = [
            {"id": 1, "type": "lpcar", "name": "civic", "doors": 4, "payload": None},
            {"id": 2, "type": "lptruck", "name": "f150", "doors": None, "payload": 1000.0},
        ]
        conn.execute(insert(LpVehicle.__table__), rows)

        # --- Act ---
        vehicles = LpVehicle.load_all(conn, order_by=LpVehicle.c.id)

    # --- Assert ---
    assert [type(vehicle) for vehicle in vehicles] == [LpCar, LpTruck]
    assert vehicles[0].doors == 4
    assert vehicles[1].payload == 1000.0


def test_sqlmodel_load_all_hydrates_columns_and_non_column_defaults() -> None:
    """Column values come from the row; ``display_name`` has no column, so it gets its declared default."""
    # --- Arrange ---
    with _connection() as conn:
        conn.execute(insert(LpModelHero.__table__), [{"id": 1, "name": "deadpond"}])

        # --- Act ---
        heroes = LpModelHero.load_all(conn)

    # --- Assert ---
    assert len(heroes) == 1
    assert heroes[0].id == 1
    assert heroes[0].name == "deadpond"
    assert heroes[0].display_name == "anonymous"


def test_load_all_runs_field_validators_for_sqldataclass_and_sqlmodel() -> None:
    """Both model types validate loaded rows, so the stored padding is stripped by ``strip_name`` in each."""
    # --- Arrange ---
    with _connection() as conn:
        conn.execute(insert(LpStrippedHero.__table__), [{"id": 1, "name": "  padded  "}])
        conn.execute(insert(LpStrippedModelHero.__table__), [{"id": 1, "name": "  padded  "}])

        # --- Act ---
        dataclass_hero = LpStrippedHero.load_all(conn)[0]
        model_hero = LpStrippedModelHero.load_all(conn)[0]

    # --- Assert ---
    assert dataclass_hero.name == "padded"
    assert model_hero.name == "padded"


def test_loaded_sqlmodel_behaves_like_a_constructed_one() -> None:
    """Validation records the set fields, so assignment, equality and copying work on loaded objects."""
    # --- Arrange ---
    with _connection() as conn:
        conn.execute(insert(LpModelHero.__table__), [{"id": 1, "name": "deadpond"}])

        # --- Act ---
        hero = LpModelHero.load_all(conn)[0]

    # --- Assert ---
    assert hero == LpModelHero(id=1, name="deadpond")
    assert hero.model_fields_set == {"id", "name"}
    assert hero.model_copy(update={"name": "copy"}).name == "copy"
    hero.name = "renamed"
    assert hero.name == "renamed"


def test_aliased_field_loads_through_load_all_and_load_one() -> None:
    """Insert stores ``display_name`` under its field name; both loads must read it back (positional and dict path)."""
    # --- Arrange ---
    with _connection() as conn:
        LpProfile(id=1, displayName="ann").insert(conn)

        # --- Act ---
        loaded_all = LpProfile.load_all(conn)
        loaded_one = LpProfile.load_one(conn, where=LpProfile.c.id == 1)

    # --- Assert ---
    assert loaded_all == [LpProfile(id=1, displayName="ann")]
    assert loaded_one == LpProfile(id=1, displayName="ann")


def test_aliased_field_loads_from_a_column_subset() -> None:
    """Without ``id`` in the SELECT, ``display_name`` goes by keyword and must be accepted under its name."""
    # --- Arrange ---
    with _connection() as conn:
        LpProfile(id=1, displayName="ann").insert(conn)

        # --- Act ---
        profiles = load_all(conn, select(LpProfile.c.display_name), LpProfile)

    # --- Assert ---
    assert profiles == [LpProfile(id=None, displayName="ann")]


def test_aliased_fields_load_through_relationships() -> None:
    """One-to-many children, a many-to-one target and many-to-many targets each go through their own load path."""
    # --- Arrange ---
    with _connection() as conn:
        LpTeam(id=1, teamName="owls").insert(conn)
        LpMember(id=1, nickName="ann", team_id=1).insert(conn)
        LpBadgeHolder(id=1).insert(conn)
        LpBadge(id=1, badgeLabel="gold").insert(conn)
        LpMemberBadgeLink(id=1, member_id=1, badge_id=1).insert(conn)

        # --- Act ---
        team = LpTeam.load_all(conn)[0]
        member = LpMember.load_one(conn, where=LpMember.c.id == 1)
        holder = LpBadgeHolder.load_all(conn)[0]

    # --- Assert ---
    assert team.team_name == "owls"
    assert [child.nick_name for child in team.members] == ["ann"]
    assert member is not None
    assert member.team is not None
    assert member.team.team_name == "owls"
    assert [badge.badge_label for badge in holder.badges] == ["gold"]


def test_aliased_field_of_a_single_table_child_keeps_its_value() -> None:
    """STI children ignore unknown input, so an unread ``pet_name`` used to load silently as its default."""
    # --- Arrange ---
    with _connection() as conn:
        LpDog(id=1, petName="rex").insert(conn)

        # --- Act ---
        through_base = LpAnimal.load_all(conn)
        through_child = LpDog.load_all(conn)

    # --- Assert ---
    assert through_base == [LpDog(id=1, kind="lpdog", petName="rex")]
    assert through_child == [LpDog(id=1, kind="lpdog", petName="rex")]


def test_aliased_field_of_a_joined_table_child_loads() -> None:
    """The JTI child reads its own table joined to the parent's; ``badge_code`` comes from the child table."""
    # --- Arrange ---
    with _connection() as conn:
        LpEmployee(id=1, name="bob", badgeCode="E7").insert(conn)

        # --- Act ---
        loaded_all = LpEmployee.load_all(conn)
        loaded_one = LpEmployee.load_one(conn, where=LpEmployee.c.id == 1)

    # --- Assert ---
    assert loaded_all == [LpEmployee(id=1, name="bob", badgeCode="E7")]
    assert loaded_one == LpEmployee(id=1, name="bob", badgeCode="E7")


def test_query_labelled_with_the_alias_still_loads() -> None:
    """``load_all`` takes any pydantic dataclass; a row keyed by the alias must keep working."""
    # --- Arrange ---
    with _connection() as conn:
        LpProfile(id=1, displayName="ann").insert(conn)
        query = select(LpProfile.c.display_name.label("displayName"))

        # --- Act ---
        labelled = load_all(conn, query, LpLabelled)

    # --- Assert ---
    assert labelled == [LpLabelled(displayName="ann")]


def test_init_false_column_loads_its_stored_value() -> None:
    """``hits`` is no ``__init__`` argument but a column; loading must keep the stored 5 instead of the default."""
    # --- Arrange ---
    with _connection() as conn:
        LpCounter(id=1).insert(conn)
        conn.execute(update(LpCounter.__table__).values(hits=5))

        # --- Act ---
        loaded_all = LpCounter.load_all(conn)
        loaded_one = LpCounter.load_one(conn, where=LpCounter.c.id == 1)

    # --- Assert ---
    assert [counter.hits for counter in loaded_all] == [5]
    assert loaded_one is not None
    assert loaded_one.hits == 5
