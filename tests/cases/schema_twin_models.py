"""Models with the same table names in the schemas ``live`` and ``archive``.

Imported only by the fixture in ``test_schema_identity.py``: SQLite has no such schemas unless they are
attached, so these tables must stay out of ``SQLDataclass.metadata`` for other test modules.
No ``from __future__ import annotations``: STI children skip string-annotated columns.
"""

from sqldataclass import Field, Relationship, SQLDataclass


class LiveTwinHero(SQLDataclass, table=True):
    __tablename__ = "twin_hero"
    __table_args__ = {"schema": "live"}
    id: int = Field(primary_key=True)
    name: str
    team_id: int | None = Field(default=None, foreign_key="live.twin_team.id")


class LiveTwinTeam(SQLDataclass, table=True):
    __tablename__ = "twin_team"
    __table_args__ = {"schema": "live"}
    id: int = Field(primary_key=True)
    name: str
    heroes: list[LiveTwinHero] = Relationship()


class ArchiveTwinHero(SQLDataclass, table=True):
    __tablename__ = "twin_hero"
    __table_args__ = {"schema": "archive"}
    id: int = Field(primary_key=True)
    name: str
    team_id: int | None = Field(default=None, foreign_key="archive.twin_team.id")
    origin_team_id: int | None = Field(default=None, foreign_key="live.twin_team.id")


class ArchiveTwinTeam(SQLDataclass, table=True):
    __tablename__ = "twin_team"
    __table_args__ = {"schema": "archive"}
    id: int = Field(primary_key=True)
    name: str
    heroes: list[ArchiveTwinHero] = Relationship()


class LiveTwinVehicle(SQLDataclass, table=True):
    __tablename__ = "twin_vehicle"
    __table_args__ = {"schema": "live"}
    __discriminator__ = "type"
    id: int | None = Field(default=None, primary_key=True)
    type: str = ""
    name: str = ""


class LiveTwinCar(LiveTwinVehicle):
    __discriminator_value__ = "car"
    doors: int | None = None


class ArchiveTwinVehicle(SQLDataclass, table=True):
    __tablename__ = "twin_vehicle"
    __table_args__ = {"schema": "archive"}
    __discriminator__ = "type"
    id: int | None = Field(default=None, primary_key=True)
    type: str = ""
    name: str = ""


class ArchiveTwinCar(ArchiveTwinVehicle):
    __discriminator_value__ = "car"
    archived_reason: str | None = None


class SchemaFkTeam(SQLDataclass, table=True):
    __tablename__ = "schema_fk_team"
    __table_args__ = {"schema": "live"}
    id: int | None = Field(default=None, primary_key=True)
    name: str


class SchemaFkHero(SQLDataclass, table=True):
    __tablename__ = "schema_fk_hero"
    __table_args__ = {"schema": "live"}
    id: int | None = Field(default=None, primary_key=True)
    name: str
    team: SchemaFkTeam | None = Relationship()


class SchemaFkPerson(SQLDataclass, table=True):
    __tablename__ = "schema_fk_person"
    __table_args__ = {"schema": "live"}
    id: int | None = Field(default=None, primary_key=True)
    name: str


class SchemaFkEmployee(SchemaFkPerson, table=True):
    __tablename__ = "schema_fk_employee"
    __table_args__ = {"schema": "live"}
    department: str = ""
