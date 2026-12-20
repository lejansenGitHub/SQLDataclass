"""Unit tests for relationships a joined-table child inherits from its parent; SQLite."""

from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import create_engine
from sqlalchemy.engine import Connection

from sqldataclass import Field, Relationship, SQLDataclass


class JirTeam(SQLDataclass, table=True):
    __tablename__ = "jir_teams"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class JirBadge(SQLDataclass, table=True):
    __tablename__ = "jir_badges"
    id: int | None = Field(default=None, primary_key=True)
    label: str = ""
    person_id: int = Field(foreign_key="jir_persons.id")


class JirSkill(SQLDataclass, table=True):
    __tablename__ = "jir_skills"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""


class JirPersonSkillLink(SQLDataclass, table=True):
    __tablename__ = "jir_person_skill_links"
    id: int | None = Field(default=None, primary_key=True)
    person_id: int = Field(foreign_key="jir_persons.id")
    skill_id: int = Field(foreign_key="jir_skills.id")


class JirPerson(SQLDataclass, table=True):
    """Joined-table root with one relationship of each kind."""

    __tablename__ = "jir_persons"
    id: int | None = Field(default=None, primary_key=True)
    name: str = ""
    team_id: int | None = Field(default=None, foreign_key="jir_teams.id")
    team: JirTeam | None = Relationship()
    badges: list[JirBadge] = Relationship()
    skills: list[JirSkill] = Relationship(link_model=JirPersonSkillLink)


class JirEmployee(JirPerson, table=True):
    """Its own foreign key to the teams sits next to the inherited one on the parent table."""

    __tablename__ = "jir_employees"
    role: str = ""
    backup_team_id: int | None = Field(default=None, foreign_key="jir_teams.id")
    backup_team: JirTeam | None = Relationship()


class JirLead(JirEmployee, table=True):
    """Second level: inherits the relationships of both ancestors."""

    __tablename__ = "jir_leads"
    reports: int = 0


@contextmanager
def _connection() -> Iterator[Connection]:
    """Connection to a fresh in-memory database with all tables of this module."""
    engine = create_engine("sqlite:///:memory:")
    tables = [
        JirTeam.__table__,
        JirBadge.__table__,
        JirSkill.__table__,
        JirPersonSkillLink.__table__,
        JirPerson.__table__,
        JirEmployee.__table__,
        JirLead.__table__,
    ]
    SQLDataclass.metadata.create_all(engine, tables=tables)
    try:
        with engine.connect() as conn:
            yield conn
    finally:
        engine.dispose()


def test_joined_table_child_has_parent_relationships() -> None:
    """The child's relationships are the parent's plus its own, at every level."""
    # --- Arrange ---
    expected_employee_relationships = {"team", "badges", "skills", "backup_team"}

    # --- Act ---
    employee_relationships = set(JirEmployee.__relationships__)
    lead_relationships = set(JirLead.__relationships__)

    # --- Assert ---
    assert employee_relationships == expected_employee_relationships
    assert lead_relationships == expected_employee_relationships


def test_inherited_many_to_one_loads_through_parent_foreign_key() -> None:
    """``team`` loads through the parent's ``team_id``, not the child's own foreign key to the same table."""
    # --- Arrange ---
    with _connection() as conn:
        core, backup = JirTeam(name="core"), JirTeam(name="backup")
        JirTeam.insert_many(conn, objects=[core, backup], returning=True)
        JirEmployee(name="Ada", team_id=core.id, backup_team_id=backup.id).insert(conn)

        # --- Act ---
        loaded_all = JirEmployee.load_all(conn)
        loaded_one = JirEmployee.load_one(conn)

    # --- Assert ---
    for employee in (*loaded_all, loaded_one):
        assert employee is not None
        assert employee.team == JirTeam(id=core.id, name="core")
        assert employee.backup_team == JirTeam(id=backup.id, name="backup")


def test_inherited_collections_load_on_child() -> None:
    """The parent's one-to-many and many-to-many load on the child, matched by the shared primary key."""
    # --- Arrange ---
    with _connection() as conn:
        employee = JirEmployee(name="Ada")
        employee.insert(conn)
        assert employee.id is not None
        skill = JirSkill(name="sql")
        skill.insert(conn)
        assert skill.id is not None
        JirBadge(label="mentor", person_id=employee.id).insert(conn)
        JirPersonSkillLink(person_id=employee.id, skill_id=skill.id).insert(conn)

        # --- Act ---
        loaded = JirEmployee.load_one(conn)

    # --- Assert ---
    assert loaded is not None
    assert [badge.label for badge in loaded.badges] == ["mentor"]
    assert [skill.name for skill in loaded.skills] == ["sql"]


def test_inherited_many_to_one_cascades_on_insert() -> None:
    """Inserting a child with an unsaved ``team`` inserts the team first and stores its key in ``team_id``."""
    # --- Arrange ---
    lead = JirLead(name="Ada", team=JirTeam(name="core"))

    with _connection() as conn:
        # --- Act ---
        lead.insert(conn)
        loaded = JirLead.load_one(conn)

    # --- Assert ---
    assert lead.team_id is not None
    assert loaded is not None
    assert loaded.team == JirTeam(id=lead.team_id, name="core")


def test_inherited_many_to_one_cascades_on_insert_many() -> None:
    """``insert_many`` cascades the parent's many-to-one too, one shared target inserted once."""
    # --- Arrange ---
    core = JirTeam(name="core")
    employees = [JirEmployee(name="Ada", team=core), JirEmployee(name="Bob", team=core)]

    with _connection() as conn:
        # --- Act ---
        JirEmployee.insert_many(conn, objects=employees)
        teams = JirTeam.load_all(conn)

    # --- Assert ---
    assert teams == [JirTeam(id=core.id, name="core")]
    assert [employee.team_id for employee in employees] == [core.id, core.id]
