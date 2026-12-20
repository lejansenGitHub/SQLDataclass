"""Models and data for the relationship benchmarks in ``readme_tables``.

Two scenarios, each modelled once with SQLDataclass and once with the SQLAlchemy ORM:

- one-to-many: teams with their heroes (``TEAM_COUNT`` teams, ``HERO_COUNT`` heroes);
- many-to-one plus many-to-many: heroes with their team and their tags
  (``TAG_COUNT`` tags, ``TAGS_PER_HERO`` tags per hero).
"""

from typing import Any

from sqlalchemy import Column, ForeignKey, Integer, String, Table, insert
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, relationship

from sqldataclass import Field, Relationship, SQLDataclass

TEAM_COUNT = 100
HERO_COUNT = 5_000
TAG_COUNT = 20
TAGS_PER_HERO = 3


class SdcTeamWithHeroes(SQLDataclass, table=True):
    __tablename__ = "bench_rel_sdc_otm_teams"
    id: int = Field(primary_key=True)
    name: str = ""
    heroes: list["SdcHeroOfTeam"] = Relationship()


class SdcHeroOfTeam(SQLDataclass, table=True):
    __tablename__ = "bench_rel_sdc_otm_heroes"
    id: int = Field(primary_key=True)
    name: str = ""
    team_id: int = Field(foreign_key="bench_rel_sdc_otm_teams.id")


class SdcTeam(SQLDataclass, table=True):
    __tablename__ = "bench_rel_sdc_teams"
    id: int = Field(primary_key=True)
    name: str = ""


class SdcTag(SQLDataclass, table=True):
    __tablename__ = "bench_rel_sdc_tags"
    id: int = Field(primary_key=True)
    name: str = ""


class SdcHeroTag(SQLDataclass, table=True):
    __tablename__ = "bench_rel_sdc_hero_tags"
    hero_id: int = Field(primary_key=True, foreign_key="bench_rel_sdc_heroes.id")
    tag_id: int = Field(primary_key=True, foreign_key="bench_rel_sdc_tags.id")


class SdcHero(SQLDataclass, table=True):
    __tablename__ = "bench_rel_sdc_heroes"
    id: int = Field(primary_key=True)
    name: str = ""
    team_id: int = Field(foreign_key="bench_rel_sdc_teams.id")
    team: SdcTeam | None = Relationship()
    tags: list[SdcTag] = Relationship(link_model=SdcHeroTag)


class RelationshipBase(DeclarativeBase):
    pass


class OrmTeamWithHeroes(RelationshipBase):
    __tablename__ = "bench_rel_orm_otm_teams"
    id = Column(Integer, primary_key=True)
    name = Column(String, default="")
    heroes = relationship("OrmHeroOfTeam")


class OrmHeroOfTeam(RelationshipBase):
    __tablename__ = "bench_rel_orm_otm_heroes"
    id = Column(Integer, primary_key=True)
    name = Column(String, default="")
    team_id = Column(Integer, ForeignKey("bench_rel_orm_otm_teams.id"))


class OrmTeam(RelationshipBase):
    __tablename__ = "bench_rel_orm_teams"
    id = Column(Integer, primary_key=True)
    name = Column(String, default="")


class OrmTag(RelationshipBase):
    __tablename__ = "bench_rel_orm_tags"
    id = Column(Integer, primary_key=True)
    name = Column(String, default="")


orm_hero_tags = Table(
    "bench_rel_orm_hero_tags",
    RelationshipBase.metadata,
    Column("hero_id", Integer, ForeignKey("bench_rel_orm_heroes.id"), primary_key=True),
    Column("tag_id", Integer, ForeignKey("bench_rel_orm_tags.id"), primary_key=True),
)


class OrmHero(RelationshipBase):
    __tablename__ = "bench_rel_orm_heroes"
    id = Column(Integer, primary_key=True)
    name = Column(String, default="")
    team_id = Column(Integer, ForeignKey("bench_rel_orm_teams.id"))
    team = relationship(OrmTeam)
    tags = relationship(OrmTag, secondary=orm_hero_tags)


def team_rows() -> list[dict[str, Any]]:
    """The ``TEAM_COUNT`` team rows."""
    return [{"id": team_id, "name": f"team_{team_id}"} for team_id in range(TEAM_COUNT)]


def hero_rows() -> list[dict[str, Any]]:
    """The ``HERO_COUNT`` hero rows, spread evenly over the teams."""
    return [
        {"id": hero_id, "name": f"hero_{hero_id}", "team_id": hero_id % TEAM_COUNT} for hero_id in range(HERO_COUNT)
    ]


def tag_rows() -> list[dict[str, Any]]:
    """The ``TAG_COUNT`` tag rows."""
    return [{"id": tag_id, "name": f"tag_{tag_id}"} for tag_id in range(TAG_COUNT)]


def hero_tag_rows() -> list[dict[str, Any]]:
    """``TAGS_PER_HERO`` consecutive tags per hero."""
    return [
        {"hero_id": hero_id, "tag_id": (hero_id + offset) % TAG_COUNT}
        for hero_id in range(HERO_COUNT)
        for offset in range(TAGS_PER_HERO)
    ]


def seed_relationship_tables(engine: Engine) -> None:
    """Insert the same teams, heroes, tags and links into the SQLDataclass and the ORM tables."""
    tables_and_rows = [
        (SdcTeamWithHeroes.__table__, team_rows()),
        (SdcHeroOfTeam.__table__, hero_rows()),
        (SdcTeam.__table__, team_rows()),
        (SdcTag.__table__, tag_rows()),
        (SdcHero.__table__, hero_rows()),
        (SdcHeroTag.__table__, hero_tag_rows()),
        (OrmTeamWithHeroes.__table__, team_rows()),
        (OrmHeroOfTeam.__table__, hero_rows()),
        (OrmTeam.__table__, team_rows()),
        (OrmTag.__table__, tag_rows()),
        (OrmHero.__table__, hero_rows()),
        (orm_hero_tags, hero_tag_rows()),
    ]
    with engine.begin() as conn:
        for table, rows in tables_and_rows:
            conn.execute(insert(table), rows)
