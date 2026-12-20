"""Regenerate the README performance tables (SQLite, 100k rows, 20 fields).

Run from the repository root::

    uv run python -m benchmarks.readme_tables

With ``SQLDATACLASS_PG_URL`` set (e.g. ``postgresql+psycopg://user:pass@localhost/db``),
the loading table is also measured on PostgreSQL; the benchmark tables there are
dropped and recreated.

Time and memory are measured in separate runs: ``tracemalloc`` slows every
allocation down (about 3x for ``load_all``), so a time taken while it traces
is not the real speed. Time is the median of ``REPEATS`` runs; B/row is the
memory the returned list still holds, divided by the row count.

``tracemalloc`` sees Python allocations only. On PostgreSQL the script also
measures the whole process: each approach runs once in a fresh subprocess,
and the rise of its peak resident set size over the state after imports and
a first query is divided by the row count. That includes the driver's result
buffer and every other C-level allocation.
"""

from __future__ import annotations

import dataclasses
import gc
import operator
import os
import platform
import resource
import statistics
import subprocess
import sys
import time
import tracemalloc
from collections.abc import Callable
from typing import Any

import pydantic
import sqlalchemy
import sqlmodel
from pydantic.dataclasses import dataclass as pydantic_dataclass
from sqlalchemy import create_engine, insert, text
from sqlalchemy import select as sa_select
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, joinedload, selectinload
from sqlmodel import Session as SQLModelSession
from sqlmodel import SQLModel, select

from benchmarks.relationship_models import (
    HERO_COUNT,
    TAG_COUNT,
    TAGS_PER_HERO,
    TEAM_COUNT,
    OrmHero,
    OrmTeamWithHeroes,
    RelationshipBase,
    SdcHero,
    SdcTeamWithHeroes,
    seed_relationship_tables,
)
from sqldataclass import SQLDataclass
from sqldataclass import SQLModel as OurSQLModel
from tests.performance_tests.test_comparison_benchmarks import (
    SAMPLE_ROW,
    BenchBaseModel,
    BenchOurSQLModel,
    BenchSA,
    BenchSDC,
    BenchSM,
    _row,
    _SABase,
)

ROW_COUNT = 100_000
"""Larger than the CI benchmarks' 10k so fixed per-call costs don't dominate the times."""
REPEATS = 15

StdlibRow = dataclasses.make_dataclass(
    "StdlibRow",
    [(name, type(value)) for name, value in SAMPLE_ROW.items()],
    slots=True,
)
PydanticRow = pydantic_dataclass(
    dataclasses.make_dataclass(
        "PydanticRow",
        [(name, type(value)) for name, value in SAMPLE_ROW.items()],
        slots=True,
    )
)

Approach = tuple[str, Callable[[], list[Any]]]


def median_milliseconds(build: Callable[[], list[Any]]) -> float:
    """Median wall time of ``build`` over ``REPEATS`` runs, after one warmup."""
    build()
    timings = []
    for _ in range(REPEATS):
        gc.collect()
        start = time.perf_counter()
        build()
        timings.append((time.perf_counter() - start) * 1000)
    return statistics.median(timings)


def traced_bytes(build: Callable[[], list[Any]]) -> tuple[int, int, int]:
    """Retained bytes, peak bytes and result length of one ``build`` call, after one warmup.

    Retained is what the returned list still holds; peak is the highest
    traced allocation during the call, which sets the memory a server needs.
    """
    build()
    gc.collect()
    tracemalloc.start()
    before, _ = tracemalloc.get_traced_memory()
    result = build()
    _, peak = tracemalloc.get_traced_memory()
    gc.collect()
    after, _ = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return after - before, peak - before, len(result)


def bytes_per_row(build: Callable[[], list[Any]]) -> tuple[int, int]:
    """Retained and peak bytes per row of one ``build`` call (see ``traced_bytes``)."""
    retained, peak, length = traced_bytes(build)
    assert length == ROW_COUNT
    return round(retained / ROW_COUNT), round(peak / ROW_COUNT)


def markdown_table(approaches: list[Approach]) -> str:
    """Render ``approaches`` as the README's ``Approach | B/row | Peak B/row | Time`` table."""
    memory = {label: bytes_per_row(build) for label, build in approaches}
    timing = {label: median_milliseconds(build) for label, build in approaches}
    lines = ["| Approach | B/row | Peak B/row | Time |", "|---|---:|---:|---:|"]
    lines += [
        f"| {label} | {memory[label][0]:,} | {memory[label][1]:,} | {timing[label]:,.0f} ms |"
        for label, _ in approaches
    ]
    return "\n".join(lines)


def construction_approaches() -> list[Approach]:
    """Build 100k objects from the same prebuilt row dicts, no database."""
    rows = [_row(index) for index in range(ROW_COUNT)]
    return [
        ("dict", lambda: [dict(row) for row in rows]),
        ("stdlib dataclass (`slots=True`)", lambda: [StdlibRow(**row) for row in rows]),
        ("pydantic dataclass (`slots=True`)", lambda: [PydanticRow(**row) for row in rows]),
        ("**SQLDataclass**", lambda: [BenchSDC(**row) for row in rows]),
        ("SQLAlchemy ORM", lambda: [BenchSA(**row) for row in rows]),
        ("Pydantic BaseModel", lambda: [BenchBaseModel(**row) for row in rows]),
        ("**SQLDataclass `SQLModel`**", lambda: [BenchOurSQLModel(**row) for row in rows]),
        ("SQLModel (tiangolo)", lambda: [BenchSM(**row) for row in rows]),
    ]


ALL_METADATA = (
    SQLDataclass.metadata,
    _SABase.metadata,
    OurSQLModel.metadata,
    SQLModel.metadata,
    RelationshipBase.metadata,
)


def seeded_sqlite_engine() -> Engine:
    """In-memory SQLite with the same 100k rows in every benchmark table."""
    return seeded_engine(create_engine("sqlite:///:memory:"))


def seeded_postgres_engine(url: str) -> Engine:
    """PostgreSQL at ``url``, benchmark tables recreated with the same 100k rows."""
    engine = create_engine(url)
    for metadata in ALL_METADATA:
        metadata.drop_all(engine)
    return seeded_engine(engine)


def seeded_engine(engine: Engine) -> Engine:
    """Create the benchmark tables on ``engine`` and insert the same 100k rows into each."""
    for metadata in ALL_METADATA:
        metadata.create_all(engine)
    rows = [_row(index) for index in range(ROW_COUNT)]
    with engine.begin() as conn:
        for table in (BenchSDC.__table__, BenchSA.__table__, BenchOurSQLModel.__table__, BenchSM.__table__):
            conn.execute(insert(table), rows)
    seed_relationship_tables(engine)
    return engine


def loading_approaches(engine: Engine) -> list[Approach]:
    """Load 100k rows; each approach opens its own connection or session."""
    raw_query = text("SELECT * FROM bench_cmp_sdc")

    def raw_sql(construct: Callable[..., Any]) -> list[Any]:
        with engine.connect() as conn:
            return [construct(**row) for row in conn.execute(raw_query).mappings()]

    def sqldataclass_load_all() -> list[Any]:
        with engine.connect() as conn:
            return BenchSDC.load_all(conn)

    def our_sqlmodel_load_all() -> list[Any]:
        with engine.connect() as conn:
            return BenchOurSQLModel.load_all(conn)

    def orm_query() -> list[Any]:
        with Session(engine) as session:
            return session.query(BenchSA).all()

    def tiangolo_exec() -> list[Any]:
        with SQLModelSession(engine) as session:
            return list(session.exec(select(BenchSM)).all())

    return [
        ("Raw SQL → dict", lambda: raw_sql(dict)),
        ("Raw SQL → stdlib dataclass", lambda: raw_sql(StdlibRow)),
        ("Raw SQL → pydantic dataclass", lambda: raw_sql(PydanticRow)),
        ("**SQLDataclass `load_all`**", sqldataclass_load_all),
        ("**SQLDataclass `SQLModel` `load_all`**", our_sqlmodel_load_all),
        ("SQLAlchemy ORM `Session.query`", orm_query),
        ("SQLModel (tiangolo) `session.exec`", tiangolo_exec),
    ]


def one_to_many_approaches(engine: Engine) -> list[Approach]:
    """Load all teams with their heroes; the ORM gets both of its eager strategies."""

    def sqldataclass_load_all() -> list[Any]:
        with engine.connect() as conn:
            return SdcTeamWithHeroes.load_all(conn)

    def orm_query(strategy: Callable[..., Any]) -> list[Any]:
        with Session(engine) as session:
            return session.query(OrmTeamWithHeroes).options(strategy(OrmTeamWithHeroes.heroes)).all()

    return [
        ("**SQLDataclass `load_all`**", sqldataclass_load_all),
        ("SQLAlchemy ORM + `selectinload`", lambda: orm_query(selectinload)),
        ("SQLAlchemy ORM + `joinedload`", lambda: orm_query(joinedload)),
    ]


def many_to_many_approaches(engine: Engine) -> list[Approach]:
    """Load all heroes with their team and tags; the ORM gets both of its eager strategies."""

    def sqldataclass_load_all() -> list[Any]:
        with engine.connect() as conn:
            return SdcHero.load_all(conn)

    def orm_query(strategy: Callable[..., Any]) -> list[Any]:
        with Session(engine) as session:
            return session.query(OrmHero).options(strategy(OrmHero.team), strategy(OrmHero.tags)).all()

    return [
        ("**SQLDataclass `load_all`**", sqldataclass_load_all),
        ("SQLAlchemy ORM + `selectinload`", lambda: orm_query(selectinload)),
        ("SQLAlchemy ORM + `joinedload`", lambda: orm_query(joinedload)),
    ]


def relationship_table(approaches: list[Approach], expected_length: int) -> str:
    """Render ``approaches`` as a ``Approach | Retained | Peak | Time`` table in kB for the whole result."""
    lines = ["| Approach | Retained | Peak | Time |", "|---|---:|---:|---:|"]
    for label, build in approaches:
        retained, peak, length = traced_bytes(build)
        assert length == expected_length
        lines.append(
            f"| {label} | {retained / 1000:,.0f} kB | {peak / 1000:,.0f} kB | {median_milliseconds(build):,.1f} ms |"
        )
    return "\n".join(lines)


def max_rss_bytes() -> int:
    """Peak resident set size of this process so far (``ru_maxrss`` is bytes on macOS, KiB on Linux)."""
    max_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return max_rss if sys.platform == "darwin" else max_rss * 1024


BATCH_SIZE = 5_000
"""Rows per batch for the batched approaches, a common ``yield_per`` choice."""

FIELD_NAMES = tuple(SAMPLE_ROW)
read_fields = operator.attrgetter(*FIELD_NAMES)


def batched_approaches(engine: Engine) -> list[Approach]:
    """Batched loading when the caller needs the whole result as a list.

    The ORM reads ``BATCH_SIZE`` rows at a time (``yield_per``), once keeping
    its own objects and once converting each batch to a slotted dataclass,
    its best lean option (positional construction, no per-row dict).
    ``stream=True`` reads through a server-side cursor with its own 10,000-row buffer.
    """

    def orm_batches() -> Any:
        session = Session(engine)
        return session, session.scalars(sa_select(BenchSA).execution_options(yield_per=BATCH_SIZE)).partitions()

    def orm_keep_objects() -> list[Any]:
        session, batches = orm_batches()
        with session:
            return [orm_object for batch in batches for orm_object in batch]

    def orm_convert() -> list[Any]:
        session, batches = orm_batches()
        with session:
            return [StdlibRow(*read_fields(orm_object)) for batch in batches for orm_object in batch]

    def sqldataclass_load_all() -> list[Any]:
        with engine.connect() as conn:
            return BenchSDC.load_all(conn)

    def sqldataclass_load_all_streamed() -> list[Any]:
        with engine.begin() as conn:
            return BenchSDC.load_all(conn, stream=True)

    return [
        ("SQLAlchemy ORM, `yield_per`, keeps ORM objects", orm_keep_objects),
        ("SQLAlchemy ORM, `yield_per`, converts to slotted dataclass", orm_convert),
        ("**SQLDataclass `load_all`** (no batching)", sqldataclass_load_all),
        ("**SQLDataclass `load_all(stream=True)`**", sqldataclass_load_all_streamed),
    ]


def streaming_approaches(engine: Engine) -> list[Approach]:
    """Batched loading when each batch is processed and dropped; returns one value per batch."""

    def orm_stream() -> list[Any]:
        with Session(engine) as session:
            batches = session.scalars(sa_select(BenchSA).execution_options(yield_per=BATCH_SIZE)).partitions()
            return [sum(orm_object.value for orm_object in batch) for batch in batches]

    def sqldataclass_stream() -> list[Any]:
        totals = []
        last_id = -1
        with engine.connect() as conn:
            while batch := BenchSDC.load_all(
                conn, where=BenchSDC.c.id > last_id, order_by=BenchSDC.c.id, limit=BATCH_SIZE
            ):
                totals.append(sum(row.value for row in batch))
                last_id = batch[-1].id
        return totals

    return [
        ("SQLAlchemy ORM, `yield_per` partitions", orm_stream),
        ("**SQLDataclass** keyset batches (`where`, `order_by`, `limit`)", sqldataclass_stream),
    ]


def per_row_table(approaches: list[Approach], expected_length: int) -> str:
    """Render ``approaches`` as ``Approach | Retained B/row | Peak B/row | Time``, per row of the table."""
    lines = ["| Approach | Retained B/row | Peak B/row | Time |", "|---|---:|---:|---:|"]
    for label, build in approaches:
        retained, peak, length = traced_bytes(build)
        assert length == expected_length
        lines.append(
            f"| {label} | {round(retained / ROW_COUNT):,} | {round(peak / ROW_COUNT):,} | "
            f"{median_milliseconds(build):,.0f} ms |"
        )
    return "\n".join(lines)


APPROACH_GROUPS: dict[str, tuple[Callable[[Engine], list[Approach]], int]] = {
    "loading": (loading_approaches, ROW_COUNT),
    "batched": (batched_approaches, ROW_COUNT),
    "streaming": (streaming_approaches, -(-ROW_COUNT // BATCH_SIZE)),
}


def rss_child(url: str, group: str, approach_index: int) -> None:
    """Run one approach of ``group`` once and print the rise of the peak RSS over the state before it."""
    engine = create_engine(url)
    with engine.connect() as conn:
        conn.execute(text("SELECT * FROM bench_cmp_sdc LIMIT 1")).all()
    approaches, expected_length = APPROACH_GROUPS[group]
    _, build = approaches(engine)[approach_index]
    gc.collect()
    before = max_rss_bytes()
    result = build()
    after = max_rss_bytes()
    assert len(result) == expected_length
    print(before, after)


def rss_table(url: str, group: str = "loading") -> str:
    """Whole-process peak memory per approach of ``group``, each in a fresh subprocess on the seeded database."""
    approaches, _ = APPROACH_GROUPS[group]
    lines = ["| Approach | Peak RSS rise B/row | Peak RSS of the process |", "|---|---:|---:|"]
    for approach_index, (label, _) in enumerate(approaches(create_engine(url))):
        output = subprocess.run(
            [sys.executable, "-m", "benchmarks.readme_tables", "--rss-child", group, str(approach_index)],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        before, after = (int(value) for value in output.split())
        lines.append(f"| {label} | {round((after - before) / ROW_COUNT):,} | {after / 1_000_000:,.0f} MB |")
    return "\n".join(lines)


def main() -> None:
    print(
        f"Python {platform.python_version()}, SQLAlchemy {sqlalchemy.__version__}, "
        f"pydantic {pydantic.VERSION}, sqlmodel {sqlmodel.__version__}, {platform.machine()}\n"
    )
    print("### Object construction (20 fields, 100k objects, no DB)\n")
    print(markdown_table(construction_approaches()))
    sqlite_engine = seeded_sqlite_engine()
    print("\n### Database loading — SQLite (100k rows, 20 fields)\n")
    print(markdown_table(loading_approaches(sqlite_engine)))
    relationship_sections = [
        (f"one-to-many, {TEAM_COUNT} teams with {HERO_COUNT:,} heroes", one_to_many_approaches, TEAM_COUNT),
        (
            f"many-to-one + many-to-many, {HERO_COUNT:,} heroes with team and {TAGS_PER_HERO} of {TAG_COUNT} tags",
            many_to_many_approaches,
            HERO_COUNT,
        ),
    ]
    engines = [("SQLite", sqlite_engine)]
    postgres_url = os.environ.get("SQLDATACLASS_PG_URL")
    if postgres_url:
        postgres_engine = seeded_postgres_engine(postgres_url)
        engines.append(("PostgreSQL", postgres_engine))
        print("\n### Database loading — PostgreSQL (100k rows, 20 fields)\n")
        print(markdown_table(loading_approaches(postgres_engine)))
        print("\n### Whole-process peak memory — PostgreSQL (100k rows, 20 fields)\n")
        print(rss_table(postgres_url))
        streaming_batches = -(-ROW_COUNT // BATCH_SIZE)
        print(f"\n### Batched loading, whole result kept — PostgreSQL (batches of {BATCH_SIZE:,})\n")
        print(per_row_table(batched_approaches(postgres_engine), ROW_COUNT))
        print(rss_table(postgres_url, "batched"))
        print(f"\n### Batched streaming, each batch dropped — PostgreSQL (batches of {BATCH_SIZE:,})\n")
        print(per_row_table(streaming_approaches(postgres_engine), streaming_batches))
        print(rss_table(postgres_url, "streaming"))
    for database, engine in engines:
        for title, approaches, expected_length in relationship_sections:
            print(f"\n### Relationships — {database} ({title})\n")
            print(relationship_table(approaches(engine), expected_length))


if __name__ == "__main__":
    if sys.argv[1:2] == ["--rss-child"]:
        rss_child(os.environ["SQLDATACLASS_PG_URL"], sys.argv[2], int(sys.argv[3]))
    else:
        main()
